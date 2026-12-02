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

use super::*;
use jj_server_common::EMPTY_TREE_ID_BYTES;
use jj_server_common::backend::ReadTreeRequest;
use jj_server_common::backend::backend_service_client::BackendServiceClient;
use tonic::transport::Endpoint;
use tonic::{Code, Request};

async fn spawn_empty_tree_upstream() -> String {
    use jj_server_common::backend::backend_service_server::BackendService;
    use jj_server_common::backend::*;

    struct EmptyTreeUpstream;

    fn unimpl<T>() -> Result<tonic::Response<T>, tonic::Status> {
        Err(tonic::Status::unimplemented("unused"))
    }

    #[tonic::async_trait]
    impl BackendService for EmptyTreeUpstream {
        async fn register_project(
            &self,
            _: Request<RegisterProjectRequest>,
        ) -> Result<tonic::Response<RegisterProjectResponse>, tonic::Status> {
            unimpl()
        }
        async fn register_repository(
            &self,
            _: Request<RegisterRepositoryRequest>,
        ) -> Result<tonic::Response<RegisterRepositoryResponse>, tonic::Status> {
            unimpl()
        }
        async fn delete_repository(
            &self,
            _: Request<DeleteRepositoryRequest>,
        ) -> Result<tonic::Response<DeleteRepositoryResponse>, tonic::Status> {
            unimpl()
        }
        async fn read_commit(
            &self,
            _: Request<ReadCommitRequest>,
        ) -> Result<tonic::Response<ReadCommitResponse>, tonic::Status> {
            unimpl()
        }
        async fn write_commit(
            &self,
            _: Request<WriteCommitRequest>,
        ) -> Result<tonic::Response<WriteCommitResponse>, tonic::Status> {
            unimpl()
        }
        async fn list_commits(
            &self,
            _: Request<ListCommitsRequest>,
        ) -> Result<tonic::Response<ListCommitsResponse>, tonic::Status> {
            unimpl()
        }
        async fn resolve_commit_prefix(
            &self,
            _: Request<ResolveCommitPrefixRequest>,
        ) -> Result<tonic::Response<ResolveCommitPrefixResponse>, tonic::Status> {
            unimpl()
        }
        async fn resolve_change_prefix(
            &self,
            _: Request<ResolveChangePrefixRequest>,
        ) -> Result<tonic::Response<ResolveChangePrefixResponse>, tonic::Status> {
            unimpl()
        }
        async fn read_tree(
            &self,
            request: Request<ReadTreeRequest>,
        ) -> Result<tonic::Response<ReadTreeResponse>, tonic::Status> {
            let req = request.into_inner();
            if req.tree_id.as_slice() == EMPTY_TREE_ID_BYTES {
                return Ok(tonic::Response::new(ReadTreeResponse {
                    tree_id: req.tree_id,
                    entries: Vec::new(),
                    next_page_token: String::new(),
                }));
            }
            Err(tonic::Status::not_found("tree not found"))
        }
        async fn write_tree(
            &self,
            _: Request<WriteTreeRequest>,
        ) -> Result<tonic::Response<WriteTreeResponse>, tonic::Status> {
            unimpl()
        }
        type ReadFileStream = Pin<
            Box<
                dyn futures::Stream<Item = Result<ReadFileResponse, tonic::Status>>
                    + Send
                    + 'static,
            >,
        >;
        async fn read_file(
            &self,
            _: Request<ReadFileRequest>,
        ) -> Result<tonic::Response<Self::ReadFileStream>, tonic::Status> {
            unimpl()
        }
        async fn write_file(
            &self,
            _: Request<WriteFileRequest>,
        ) -> Result<tonic::Response<WriteFileResponse>, tonic::Status> {
            unimpl()
        }
        async fn write_file_stream(
            &self,
            _: Request<tonic::Streaming<WriteFileChunk>>,
        ) -> Result<tonic::Response<WriteFileResponse>, tonic::Status> {
            unimpl()
        }
        async fn read_symlink(
            &self,
            _: Request<ReadSymlinkRequest>,
        ) -> Result<tonic::Response<ReadSymlinkResponse>, tonic::Status> {
            unimpl()
        }
        async fn write_symlink(
            &self,
            _: Request<WriteSymlinkRequest>,
        ) -> Result<tonic::Response<WriteSymlinkResponse>, tonic::Status> {
            unimpl()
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

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let incoming =
        tonic::transport::server::TcpIncoming::from_listener(listener, true, None).unwrap();
    tokio::spawn(
        Server::builder()
            .add_service(BackendServiceServer::new(EmptyTreeUpstream))
            .serve_with_incoming(incoming),
    );
    url
}

#[tokio::test]
async fn run_daemon_rejects_non_loopback_listen_address() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = DaemonConfig {
        state_dir: dir.path().join("state"),
        socket_path: None,
        listen_addr: Some("0.0.0.0:0".parse().unwrap()),
        cache_dir: dir.path().join("cache"),
        default_upstream: None,
        allowed_upstreams: Vec::new(),
        memory_cache_mb: 8,
        max_disk_cache_mb: DEFAULT_MAX_DISK_CACHE_MB,
        disable_disk_cache: false,
        idle_timeout_secs: 0,
        write_discovery_files: true,
    };
    let err = run_daemon(cfg, std::future::pending()).await.unwrap_err();
    assert!(
        err.to_string().contains("non-loopback"),
        "unexpected error: {err}"
    );
}

#[tokio::test]
async fn tcp_listener_requires_per_daemon_secret_from_0600_daemon_json() {
    let upstream_url = spawn_empty_tree_upstream().await;
    let dir = tempfile::tempdir().unwrap();
    let state_dir = dir.path().join("state");
    let cache_dir = dir.path().join("cache");
    let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
    let cfg = DaemonConfig {
        state_dir: state_dir.clone(),
        socket_path: None,
        listen_addr: Some("127.0.0.1:0".parse().unwrap()),
        cache_dir,
        default_upstream: Some(upstream_url),
        allowed_upstreams: Vec::new(),
        memory_cache_mb: 8,
        max_disk_cache_mb: DEFAULT_MAX_DISK_CACHE_MB,
        disable_disk_cache: false,
        idle_timeout_secs: 0,
        write_discovery_files: true,
    };
    let handle = tokio::spawn(async move {
        run_daemon(cfg, async move {
            let _ = stop_rx.await;
        })
        .await
    });

    let info_path = state_dir.join("daemon.json");
    let info: DaemonRuntimeInfo = loop {
        if let Ok(raw) = fs::read(&info_path)
            && let Ok(parsed) = serde_json::from_slice(&raw)
        {
            break parsed;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    };

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = fs::metadata(&info_path).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600, "daemon.json must be mode 0600");
    }

    let tcp_url = info.tcp_addr.expect("tcp_addr recorded");
    let secret = info.secret.expect("secret recorded for TCP listener");
    let channel = Endpoint::from_shared(tcp_url)
        .unwrap()
        .connect()
        .await
        .unwrap();
    let mut client = BackendServiceClient::new(channel);

    let empty_tree_req = || ReadTreeRequest {
        project_id: "repo".to_string(),
        path: String::new(),
        tree_id: EMPTY_TREE_ID_BYTES.to_vec(),
        page_size: 0,
        page_token: String::new(),
    };

    let missing_err = client
        .read_tree(Request::new(empty_tree_req()))
        .await
        .unwrap_err();
    assert_eq!(missing_err.code(), Code::Unauthenticated);

    let mut wrong_req = Request::new(empty_tree_req());
    wrong_req
        .metadata_mut()
        .insert(DAEMON_SECRET_HEADER, "wrong-secret".parse().unwrap());
    let wrong_err = client.read_tree(wrong_req).await.unwrap_err();
    assert_eq!(wrong_err.code(), Code::Unauthenticated);

    let mut valid_req = Request::new(empty_tree_req());
    valid_req
        .metadata_mut()
        .insert(DAEMON_SECRET_HEADER, secret.parse().unwrap());
    let resp = client.read_tree(valid_req).await.unwrap().into_inner();
    assert_eq!(resp.tree_id, EMPTY_TREE_ID_BYTES);

    let _ = stop_tx.send(());
    handle.await.unwrap().unwrap();
    assert!(!info_path.exists());
}

#[cfg(unix)]
#[tokio::test]
async fn state_dir_rejects_open_permissions_and_socket_parent_mode_is_preserved() {
    use std::os::unix::fs::PermissionsExt;

    let dir = tempfile::tempdir().unwrap();
    let open_state_dir = dir.path().join("open_state");
    fs::create_dir_all(&open_state_dir).unwrap();
    fs::set_permissions(&open_state_dir, fs::Permissions::from_mode(0o755)).unwrap();

    let bad_cfg = DaemonConfig {
        state_dir: open_state_dir,
        socket_path: None,
        listen_addr: Some("127.0.0.1:0".parse().unwrap()),
        cache_dir: dir.path().join("cache"),
        default_upstream: None,
        allowed_upstreams: Vec::new(),
        memory_cache_mb: 8,
        max_disk_cache_mb: DEFAULT_MAX_DISK_CACHE_MB,
        disable_disk_cache: false,
        idle_timeout_secs: 0,
        write_discovery_files: true,
    };
    let err = run_daemon(bad_cfg, std::future::pending())
        .await
        .unwrap_err();
    assert!(err.to_string().contains("0700"), "unexpected error: {err}");

    let sock_parent = dir.path().join("shared_parent");
    fs::create_dir_all(&sock_parent).unwrap();
    fs::set_permissions(&sock_parent, fs::Permissions::from_mode(0o755)).unwrap();
    let sock_path = sock_parent.join("custom.sock");

    let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
    let ok_cfg = DaemonConfig {
        state_dir: dir.path().join("private_state"),
        socket_path: Some(sock_path.clone()),
        listen_addr: None,
        cache_dir: dir.path().join("cache"),
        default_upstream: None,
        allowed_upstreams: Vec::new(),
        memory_cache_mb: 8,
        max_disk_cache_mb: DEFAULT_MAX_DISK_CACHE_MB,
        disable_disk_cache: false,
        idle_timeout_secs: 0,
        write_discovery_files: true,
    };
    let handle = tokio::spawn(async move {
        run_daemon(ok_cfg, async move {
            let _ = stop_rx.await;
        })
        .await
    });
    while !sock_path.exists() {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let parent_mode = fs::metadata(&sock_parent).unwrap().permissions().mode() & 0o777;
    assert_eq!(
        parent_mode, 0o755,
        "existing --socket parent mode must not be changed"
    );

    let _ = stop_tx.send(());
    handle.await.unwrap().unwrap();
}

#[test]
fn shutdown_cleanup_preserves_successor_daemon_files() {
    let dir = tempfile::tempdir().unwrap();
    let info_path = dir.path().join("daemon.json");
    let sock_path = dir.path().join("daemon.sock");
    fs::write(&sock_path, b"").unwrap();
    let pid = std::process::id();
    write_runtime_info(
        &info_path,
        &DaemonRuntimeInfo {
            pid: pid.wrapping_add(1),
            socket_path: Some(sock_path.to_string_lossy().into_owned()),
            tcp_addr: None,
            cache_dir: dir.path().to_string_lossy().into_owned(),
            stats_path: dir
                .path()
                .join("daemon.stats.json")
                .to_string_lossy()
                .into_owned(),
            default_upstream: None,
            started_unix_secs: 1,
            secret: None,
            wire_version: DAEMON_WIRE_VERSION,
        },
    )
    .unwrap();

    remove_runtime_files_if_owned(&info_path, pid, 1, Some(&sock_path), None);
    assert!(info_path.exists(), "must not delete successor daemon.json");
    assert!(sock_path.exists(), "must not delete successor socket");

    // Same PID with a newer `started_unix_secs` must also be treated as a successor.
    write_runtime_info(
        &info_path,
        &DaemonRuntimeInfo {
            pid,
            socket_path: Some(sock_path.to_string_lossy().into_owned()),
            tcp_addr: None,
            cache_dir: dir.path().to_string_lossy().into_owned(),
            stats_path: dir
                .path()
                .join("daemon.stats.json")
                .to_string_lossy()
                .into_owned(),
            default_upstream: None,
            started_unix_secs: 2,
            secret: None,
            wire_version: DAEMON_WIRE_VERSION,
        },
    )
    .unwrap();
    remove_runtime_files_if_owned(&info_path, pid, 1, Some(&sock_path), None);
    assert!(
        info_path.exists(),
        "must not delete daemon.json with newer started_unix_secs"
    );
    assert!(
        sock_path.exists(),
        "must not delete socket when started_unix_secs differs"
    );

    // Matching PID and timestamp removes `daemon.json`, but preserves `sock_path` if its
    // inode was replaced by another daemon.
    #[cfg(unix)]
    {
        let old_identity = socket_identity(&sock_path);
        let replacement = dir.path().join("replacement.sock");
        fs::write(&replacement, b"new").unwrap();
        fs::rename(&replacement, &sock_path).unwrap();
        remove_runtime_files_if_owned(&info_path, pid, 2, Some(&sock_path), old_identity);
        assert!(!info_path.exists(), "owned daemon.json should be removed");
        assert!(
            sock_path.exists(),
            "must not delete socket replaced with a different inode"
        );
    }
}

#[cfg(unix)]
#[tokio::test]
async fn cache_dir_rejects_open_permissions_and_symlink() {
    use std::os::unix::fs::{PermissionsExt, symlink};

    let dir = tempfile::tempdir().unwrap();

    let open_cache = dir.path().join("open_cache");
    fs::create_dir_all(&open_cache).unwrap();
    fs::set_permissions(&open_cache, fs::Permissions::from_mode(0o755)).unwrap();
    let open_cfg = DaemonConfig {
        state_dir: dir.path().join("state_open"),
        socket_path: None,
        listen_addr: Some("127.0.0.1:0".parse().unwrap()),
        cache_dir: open_cache,
        default_upstream: None,
        allowed_upstreams: Vec::new(),
        memory_cache_mb: 8,
        max_disk_cache_mb: DEFAULT_MAX_DISK_CACHE_MB,
        disable_disk_cache: false,
        idle_timeout_secs: 0,
        write_discovery_files: true,
    };
    let err = run_daemon(open_cfg, std::future::pending())
        .await
        .unwrap_err();
    assert!(err.to_string().contains("0700"), "unexpected error: {err}");

    let target_cache = dir.path().join("real_cache");
    fs::create_dir_all(&target_cache).unwrap();
    fs::set_permissions(&target_cache, fs::Permissions::from_mode(0o700)).unwrap();
    let symlink_cache = dir.path().join("symlink_cache");
    symlink(&target_cache, &symlink_cache).unwrap();
    let sym_cfg = DaemonConfig {
        state_dir: dir.path().join("state_sym"),
        socket_path: None,
        listen_addr: Some("127.0.0.1:0".parse().unwrap()),
        cache_dir: symlink_cache,
        default_upstream: None,
        allowed_upstreams: Vec::new(),
        memory_cache_mb: 8,
        max_disk_cache_mb: DEFAULT_MAX_DISK_CACHE_MB,
        disable_disk_cache: false,
        idle_timeout_secs: 0,
        write_discovery_files: true,
    };
    let err = run_daemon(sym_cfg, std::future::pending())
        .await
        .unwrap_err();
    assert!(
        err.to_string().contains("0700") || err.to_string().contains("directory"),
        "unexpected error for symlinked cache_dir: {err}"
    );
}

#[cfg(unix)]
#[tokio::test]
async fn duplicate_startup_preserves_live_stats_and_dangling_symlink_is_cleaned() {
    use std::os::unix::fs::{PermissionsExt, symlink};

    let dir = tempfile::tempdir().unwrap();
    let state_dir = dir.path().join("state");
    let cache_dir = dir.path().join("cache");
    let sock_path = dir.path().join("daemon.sock");

    // Plant a dangling symlink at `sock_path` and verify startup replaces it.
    symlink(dir.path().join("nonexistent-target"), &sock_path).unwrap();
    assert!(fs::symlink_metadata(&sock_path).is_ok());

    let upstream_url = spawn_empty_tree_upstream().await;
    let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
    let cfg1 = DaemonConfig {
        state_dir: state_dir.clone(),
        socket_path: Some(sock_path.clone()),
        listen_addr: Some("127.0.0.1:0".parse().unwrap()),
        cache_dir: cache_dir.clone(),
        default_upstream: Some(upstream_url),
        allowed_upstreams: Vec::new(),
        memory_cache_mb: 8,
        max_disk_cache_mb: DEFAULT_MAX_DISK_CACHE_MB,
        disable_disk_cache: false,
        idle_timeout_secs: 0,
        write_discovery_files: true,
    };
    let handle = tokio::spawn(async move {
        run_daemon(cfg1, async move {
            let _ = stop_rx.await;
        })
        .await
    });

    let info_path = state_dir.join("daemon.json");
    let stats_path = state_dir.join("daemon.stats.json");
    let info: DaemonRuntimeInfo = loop {
        if let Ok(raw) = fs::read(&info_path)
            && let Ok(parsed) = serde_json::from_slice(&raw)
            && stats_path.exists()
        {
            break parsed;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    };

    let stats_mode = fs::metadata(&stats_path).unwrap().permissions().mode() & 0o777;
    assert_eq!(stats_mode, 0o600, "daemon.stats.json must be mode 0600");

    let tcp_url = info.tcp_addr.expect("tcp_addr recorded");
    let secret = info.secret.expect("secret recorded");
    let channel = Endpoint::from_shared(tcp_url)
        .unwrap()
        .connect()
        .await
        .unwrap();
    let mut client = BackendServiceClient::new(channel);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    loop {
        let mut req = Request::new(ReadTreeRequest {
            project_id: "repo".to_string(),
            path: String::new(),
            tree_id: EMPTY_TREE_ID_BYTES.to_vec(),
            page_size: 0,
            page_token: String::new(),
        });
        req.metadata_mut()
            .insert(DAEMON_SECRET_HEADER, secret.parse().unwrap());
        client.read_tree(req).await.unwrap();
        if let Ok(raw) = fs::read(&stats_path)
            && let Ok(snap) = serde_json::from_slice::<crate::cache::CacheStatsSnapshot>(&raw)
            && snap.l1_hits >= 1
        {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for daemon.stats.json flush"
        );
        tokio::time::sleep(Duration::from_millis(15)).await;
    }

    // Racing duplicate daemon must fail without zeroing live `daemon.stats.json`.
    let dup_cfg = DaemonConfig {
        state_dir: state_dir.clone(),
        socket_path: Some(sock_path),
        listen_addr: None,
        cache_dir,
        default_upstream: Some("http://127.0.0.1:1".to_string()),
        allowed_upstreams: Vec::new(),
        memory_cache_mb: 8,
        max_disk_cache_mb: DEFAULT_MAX_DISK_CACHE_MB,
        disable_disk_cache: false,
        idle_timeout_secs: 0,
        write_discovery_files: true,
    };
    let err = run_daemon(dup_cfg, std::future::pending())
        .await
        .unwrap_err();
    assert!(
        err.to_string().contains("already listening"),
        "unexpected duplicate error: {err}"
    );

    let after_dup: crate::cache::CacheStatsSnapshot =
        serde_json::from_slice(&fs::read(&stats_path).unwrap()).unwrap();
    assert!(
        after_dup.l1_hits >= 1,
        "duplicate startup clobbered live daemon.stats.json: {after_dup:?}"
    );

    let _ = stop_tx.send(());
    handle.await.unwrap().unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn startup_failure_cleans_up_newly_bound_socket() {
    let dir = tempfile::tempdir().unwrap();
    let occupied = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let occupied_addr = occupied.local_addr().unwrap();
    let sock_path = dir.path().join("failed.sock");

    let cfg = DaemonConfig {
        state_dir: dir.path().join("state"),
        socket_path: Some(sock_path.clone()),
        listen_addr: Some(occupied_addr),
        cache_dir: dir.path().join("cache"),
        default_upstream: None,
        allowed_upstreams: Vec::new(),
        memory_cache_mb: 8,
        max_disk_cache_mb: DEFAULT_MAX_DISK_CACHE_MB,
        disable_disk_cache: false,
        idle_timeout_secs: 0,
        write_discovery_files: true,
    };
    assert!(run_daemon(cfg, std::future::pending()).await.is_err());
    assert!(
        fs::symlink_metadata(&sock_path).is_err(),
        "RAII guard must remove newly bound socket when startup fails"
    );
    drop(occupied);
}

#[tokio::test]
async fn idle_timeout_waits_for_active_rpc_and_then_shuts_down() {
    use jj_server_common::backend::backend_service_server::BackendService;
    use jj_server_common::backend::*;
    use tokio::sync::{Mutex, Notify};

    struct BlockingCommitUpstream {
        entered: Arc<Notify>,
        release: Arc<Mutex<Option<tokio::sync::oneshot::Receiver<()>>>>,
    }

    fn unimpl<T>() -> Result<tonic::Response<T>, tonic::Status> {
        Err(tonic::Status::unimplemented("unused"))
    }

    #[tonic::async_trait]
    impl BackendService for BlockingCommitUpstream {
        async fn register_project(
            &self,
            _: Request<RegisterProjectRequest>,
        ) -> Result<tonic::Response<RegisterProjectResponse>, tonic::Status> {
            unimpl()
        }
        async fn register_repository(
            &self,
            _: Request<RegisterRepositoryRequest>,
        ) -> Result<tonic::Response<RegisterRepositoryResponse>, tonic::Status> {
            unimpl()
        }
        async fn delete_repository(
            &self,
            _: Request<DeleteRepositoryRequest>,
        ) -> Result<tonic::Response<DeleteRepositoryResponse>, tonic::Status> {
            unimpl()
        }
        async fn read_commit(
            &self,
            request: Request<ReadCommitRequest>,
        ) -> Result<tonic::Response<ReadCommitResponse>, tonic::Status> {
            self.entered.notify_one();
            let rx = self.release.lock().await.take();
            if let Some(rx) = rx {
                let _ = rx.await;
            }
            Ok(tonic::Response::new(ReadCommitResponse {
                commit: Some(Commit {
                    commit_id: request.into_inner().commit_id,
                    change_id: vec![0x11; 16],
                    parent_commit_ids: vec![jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec()],
                    root_tree_id: vec![EMPTY_TREE_ID_BYTES.to_vec()],
                    description: "slow commit".to_string(),
                    ..Default::default()
                }),
            }))
        }
        async fn write_commit(
            &self,
            _: Request<WriteCommitRequest>,
        ) -> Result<tonic::Response<WriteCommitResponse>, tonic::Status> {
            unimpl()
        }
        async fn list_commits(
            &self,
            _: Request<ListCommitsRequest>,
        ) -> Result<tonic::Response<ListCommitsResponse>, tonic::Status> {
            unimpl()
        }
        async fn resolve_commit_prefix(
            &self,
            _: Request<ResolveCommitPrefixRequest>,
        ) -> Result<tonic::Response<ResolveCommitPrefixResponse>, tonic::Status> {
            unimpl()
        }
        async fn resolve_change_prefix(
            &self,
            _: Request<ResolveChangePrefixRequest>,
        ) -> Result<tonic::Response<ResolveChangePrefixResponse>, tonic::Status> {
            unimpl()
        }
        async fn read_tree(
            &self,
            _: Request<ReadTreeRequest>,
        ) -> Result<tonic::Response<ReadTreeResponse>, tonic::Status> {
            unimpl()
        }
        async fn write_tree(
            &self,
            _: Request<WriteTreeRequest>,
        ) -> Result<tonic::Response<WriteTreeResponse>, tonic::Status> {
            unimpl()
        }
        type ReadFileStream = Pin<
            Box<
                dyn futures::Stream<Item = Result<ReadFileResponse, tonic::Status>>
                    + Send
                    + 'static,
            >,
        >;
        async fn read_file(
            &self,
            _: Request<ReadFileRequest>,
        ) -> Result<tonic::Response<Self::ReadFileStream>, tonic::Status> {
            unimpl()
        }
        async fn write_file(
            &self,
            _: Request<WriteFileRequest>,
        ) -> Result<tonic::Response<WriteFileResponse>, tonic::Status> {
            unimpl()
        }
        async fn write_file_stream(
            &self,
            _: Request<tonic::Streaming<WriteFileChunk>>,
        ) -> Result<tonic::Response<WriteFileResponse>, tonic::Status> {
            unimpl()
        }
        async fn read_symlink(
            &self,
            _: Request<ReadSymlinkRequest>,
        ) -> Result<tonic::Response<ReadSymlinkResponse>, tonic::Status> {
            unimpl()
        }
        async fn write_symlink(
            &self,
            _: Request<WriteSymlinkRequest>,
        ) -> Result<tonic::Response<WriteSymlinkResponse>, tonic::Status> {
            unimpl()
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

    let entered = Arc::new(Notify::new());
    let (release_tx, release_rx) = tokio::sync::oneshot::channel::<()>();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let upstream_url = format!("http://{}", listener.local_addr().unwrap());
    let incoming =
        tonic::transport::server::TcpIncoming::from_listener(listener, true, None).unwrap();
    tokio::spawn(
        Server::builder()
            .add_service(BackendServiceServer::new(BlockingCommitUpstream {
                entered: Arc::clone(&entered),
                release: Arc::new(Mutex::new(Some(release_rx))),
            }))
            .serve_with_incoming(incoming),
    );

    let dir = tempfile::tempdir().unwrap();
    let state_dir = dir.path().join("state");
    let cfg = DaemonConfig {
        state_dir: state_dir.clone(),
        socket_path: None,
        listen_addr: Some("127.0.0.1:0".parse().unwrap()),
        cache_dir: dir.path().join("cache"),
        default_upstream: Some(upstream_url),
        allowed_upstreams: Vec::new(),
        memory_cache_mb: 8,
        max_disk_cache_mb: DEFAULT_MAX_DISK_CACHE_MB,
        disable_disk_cache: false,
        idle_timeout_secs: 1,
        write_discovery_files: true,
    };
    let daemon_handle = tokio::spawn(run_daemon(cfg, std::future::pending()));

    let info_path = state_dir.join("daemon.json");
    let info: DaemonRuntimeInfo = loop {
        if let Ok(raw) = fs::read(&info_path)
            && let Ok(parsed) = serde_json::from_slice(&raw)
        {
            break parsed;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    };

    let channel = Endpoint::from_shared(info.tcp_addr.unwrap())
        .unwrap()
        .connect()
        .await
        .unwrap();
    let mut client = BackendServiceClient::new(channel);
    let secret = info.secret.unwrap();
    let rpc_task = tokio::spawn(async move {
        let mut req = Request::new(ReadCommitRequest {
            project_id: "proj".to_string(),
            commit_id: vec![0x55; 20],
        });
        req.metadata_mut()
            .insert(DAEMON_SECRET_HEADER, secret.parse().unwrap());
        client.read_commit(req).await
    });

    entered.notified().await;
    // Wait past the 1s idle timeout while the RPC is still active.
    tokio::time::sleep(Duration::from_millis(1400)).await;
    assert!(
        !daemon_handle.is_finished(),
        "daemon must not shut down while an RPC is active"
    );

    let _ = release_tx.send(());
    let resp = rpc_task.await.unwrap().unwrap().into_inner();
    assert_eq!(resp.commit.unwrap().description, "slow commit");

    // Once idle after the RPC finishes, the daemon should exit automatically.
    tokio::time::timeout(Duration::from_secs(4), daemon_handle)
        .await
        .expect("daemon should shut down after idle timeout once RPC completes")
        .unwrap()
        .unwrap();
    assert!(!info_path.exists());
}

#[tokio::test]
async fn tcp_only_duplicate_daemon_fails_without_clobbering_live_discovery_or_stats() {
    let upstream_url = spawn_empty_tree_upstream().await;
    let dir = tempfile::tempdir().unwrap();
    let state_dir = dir.path().join("state");
    let cache_dir = dir.path().join("cache");
    let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
    let cfg1 = DaemonConfig {
        state_dir: state_dir.clone(),
        socket_path: None,
        listen_addr: Some("127.0.0.1:0".parse().unwrap()),
        cache_dir: cache_dir.clone(),
        default_upstream: Some(upstream_url),
        allowed_upstreams: Vec::new(),
        memory_cache_mb: 8,
        max_disk_cache_mb: DEFAULT_MAX_DISK_CACHE_MB,
        disable_disk_cache: false,
        idle_timeout_secs: 0,
        write_discovery_files: true,
    };
    let handle = tokio::spawn(async move {
        run_daemon(cfg1, async move {
            let _ = stop_rx.await;
        })
        .await
    });

    let info_path = state_dir.join("daemon.json");
    let stats_path = state_dir.join("daemon.stats.json");
    let lock_path = state_dir.join("daemon.instance.lock");
    let info: DaemonRuntimeInfo = loop {
        if let Ok(raw) = fs::read(&info_path)
            && let Ok(parsed) = serde_json::from_slice(&raw)
            && stats_path.exists()
        {
            break parsed;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    };

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let lock_mode = fs::metadata(&lock_path).unwrap().permissions().mode() & 0o777;
        assert_eq!(lock_mode, 0o600, "daemon.instance.lock must be mode 0600");
    }

    let tcp_url = info.tcp_addr.clone().expect("tcp_addr recorded");
    let secret = info.secret.clone().expect("secret recorded");
    let channel = Endpoint::from_shared(tcp_url)
        .unwrap()
        .connect()
        .await
        .unwrap();
    let mut client = BackendServiceClient::new(channel);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    loop {
        let mut req = Request::new(ReadTreeRequest {
            project_id: "repo".to_string(),
            path: String::new(),
            tree_id: EMPTY_TREE_ID_BYTES.to_vec(),
            page_size: 0,
            page_token: String::new(),
        });
        req.metadata_mut()
            .insert(DAEMON_SECRET_HEADER, secret.parse().unwrap());
        client.read_tree(req).await.unwrap();
        if let Ok(raw) = fs::read(&stats_path)
            && let Ok(snap) = serde_json::from_slice::<crate::cache::CacheStatsSnapshot>(&raw)
            && snap.l1_hits >= 1
        {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for daemon.stats.json flush"
        );
        tokio::time::sleep(Duration::from_millis(15)).await;
    }
    let info_before = fs::read(&info_path).unwrap();

    // A second TCP-only daemon targeting the same `state_dir` must fail immediately on the
    // exclusive `daemon.instance.lock` without clobbering `daemon.json` or zeroing stats.
    let dup_cfg = DaemonConfig {
        state_dir: state_dir.clone(),
        socket_path: None,
        listen_addr: Some("127.0.0.1:0".parse().unwrap()),
        cache_dir: cache_dir.clone(),
        default_upstream: Some("http://127.0.0.1:2".to_string()),
        allowed_upstreams: Vec::new(),
        memory_cache_mb: 8,
        max_disk_cache_mb: DEFAULT_MAX_DISK_CACHE_MB,
        disable_disk_cache: false,
        idle_timeout_secs: 0,
        write_discovery_files: true,
    };
    let err = run_daemon(dup_cfg, std::future::pending())
        .await
        .unwrap_err();
    assert!(
        err.to_string().contains("already listening"),
        "unexpected TCP-only duplicate error: {err}"
    );

    assert_eq!(
        fs::read(&info_path).unwrap(),
        info_before,
        "duplicate TCP-only daemon must not clobber live daemon.json"
    );
    let after_dup: crate::cache::CacheStatsSnapshot =
        serde_json::from_slice(&fs::read(&stats_path).unwrap()).unwrap();
    assert!(
        after_dup.l1_hits >= 1,
        "duplicate TCP-only daemon must not zero live daemon.stats.json: {after_dup:?}"
    );

    let _ = stop_tx.send(());
    handle.await.unwrap().unwrap();
    assert!(!info_path.exists());

    // After the first daemon shuts down, a fresh TCP-only daemon can acquire the lock again.
    let (stop2_tx, stop2_rx) = tokio::sync::oneshot::channel::<()>();
    let cfg2 = DaemonConfig {
        state_dir: state_dir.clone(),
        socket_path: None,
        listen_addr: Some("127.0.0.1:0".parse().unwrap()),
        cache_dir,
        default_upstream: Some("http://127.0.0.1:1".to_string()),
        allowed_upstreams: Vec::new(),
        memory_cache_mb: 8,
        max_disk_cache_mb: DEFAULT_MAX_DISK_CACHE_MB,
        disable_disk_cache: false,
        idle_timeout_secs: 0,
        write_discovery_files: true,
    };
    let handle2 = tokio::spawn(async move {
        run_daemon(cfg2, async move {
            let _ = stop2_rx.await;
        })
        .await
    });
    while !info_path.exists() {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let _ = stop2_tx.send(());
    handle2.await.unwrap().unwrap();
    assert!(!info_path.exists());
}

#[cfg(unix)]
#[tokio::test]
async fn explicit_socket_without_discovery_files_leaves_state_dir_untouched() {
    let dir = tempfile::tempdir().unwrap();
    let untouched_state = dir.path().join("untouched_state");
    let sock_path = dir.path().join("adhoc.sock");
    let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();

    let cfg = DaemonConfig {
        state_dir: untouched_state.clone(),
        socket_path: Some(sock_path.clone()),
        listen_addr: None,
        cache_dir: dir.path().join("cache"),
        default_upstream: Some("http://127.0.0.1:1".to_string()),
        allowed_upstreams: Vec::new(),
        memory_cache_mb: 8,
        max_disk_cache_mb: DEFAULT_MAX_DISK_CACHE_MB,
        disable_disk_cache: false,
        idle_timeout_secs: 0,
        write_discovery_files: false,
    };
    let handle = tokio::spawn(async move {
        run_daemon(cfg, async move {
            let _ = stop_rx.await;
        })
        .await
    });

    while !sock_path.exists() {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(
        !untouched_state.exists(),
        "legacy --socket mode without discovery files must not create or touch state_dir"
    );

    let _ = stop_tx.send(());
    handle.await.unwrap().unwrap();
    assert!(
        !sock_path.exists(),
        "owned ad-hoc socket should be cleaned up on graceful shutdown"
    );
}

#[cfg(unix)]
#[tokio::test]
async fn explicit_socket_with_disable_disk_cache_leaves_state_and_cache_dirs_untouched() {
    let dir = tempfile::tempdir().unwrap();
    let untouched_state = dir.path().join("untouched_state");
    let untouched_cache = dir.path().join("untouched_cache");
    let sock_path = dir.path().join("adhoc-ram-only.sock");
    let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();

    let cfg = DaemonConfig {
        state_dir: untouched_state.clone(),
        socket_path: Some(sock_path.clone()),
        listen_addr: None,
        cache_dir: untouched_cache.clone(),
        default_upstream: Some("http://127.0.0.1:1".to_string()),
        allowed_upstreams: Vec::new(),
        memory_cache_mb: 8,
        max_disk_cache_mb: DEFAULT_MAX_DISK_CACHE_MB,
        disable_disk_cache: true,
        idle_timeout_secs: 0,
        write_discovery_files: false,
    };
    let handle = tokio::spawn(async move {
        run_daemon(cfg, async move {
            let _ = stop_rx.await;
        })
        .await
    });

    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while tokio::net::UnixStream::connect(&sock_path).await.is_err() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for RAM-only ad-hoc socket daemon"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(
        !untouched_state.exists(),
        "legacy --socket + --disable-disk-cache must not create or touch state_dir"
    );
    assert!(
        !untouched_cache.exists(),
        "legacy --socket + --disable-disk-cache must not create or touch cache_dir"
    );

    let _ = stop_tx.send(());
    handle.await.unwrap().unwrap();
    assert!(
        !sock_path.exists(),
        "owned ad-hoc socket should be cleaned up on graceful shutdown"
    );
    assert!(
        !untouched_state.exists(),
        "shutdown must leave untouched state_dir absent"
    );
    assert!(
        !untouched_cache.exists(),
        "shutdown must leave untouched cache_dir absent"
    );
}

#[cfg(unix)]
#[tokio::test]
async fn socket_startup_refuses_to_unlink_regular_file_or_directory_but_cleans_stale_socket() {
    let dir = tempfile::tempdir().unwrap();
    let cache_dir = dir.path().join("cache");

    // Regular file at `--socket` must fail and remain untouched.
    let regular_file = dir.path().join("important.txt");
    fs::write(&regular_file, b"keep-me").unwrap();
    let file_cfg = DaemonConfig {
        state_dir: PathBuf::new(),
        socket_path: Some(regular_file.clone()),
        listen_addr: None,
        cache_dir: cache_dir.clone(),
        default_upstream: Some("http://127.0.0.1:1".to_string()),
        allowed_upstreams: Vec::new(),
        memory_cache_mb: 8,
        max_disk_cache_mb: DEFAULT_MAX_DISK_CACHE_MB,
        disable_disk_cache: false,
        idle_timeout_secs: 0,
        write_discovery_files: false,
    };
    let err = run_daemon(file_cfg, std::future::pending())
        .await
        .unwrap_err();
    assert!(
        err.to_string().contains("non-socket"),
        "unexpected regular-file error: {err}"
    );
    assert_eq!(fs::read(&regular_file).unwrap(), b"keep-me");

    // Directory at `--socket` must fail and remain untouched.
    let dir_path = dir.path().join("existing_dir");
    fs::create_dir(&dir_path).unwrap();
    let dir_cfg = DaemonConfig {
        state_dir: PathBuf::new(),
        socket_path: Some(dir_path.clone()),
        listen_addr: None,
        cache_dir: cache_dir.clone(),
        default_upstream: Some("http://127.0.0.1:1".to_string()),
        allowed_upstreams: Vec::new(),
        memory_cache_mb: 8,
        max_disk_cache_mb: DEFAULT_MAX_DISK_CACHE_MB,
        disable_disk_cache: false,
        idle_timeout_secs: 0,
        write_discovery_files: false,
    };
    let err = run_daemon(dir_cfg, std::future::pending())
        .await
        .unwrap_err();
    assert!(
        err.to_string().contains("non-socket"),
        "unexpected directory error: {err}"
    );
    assert!(dir_path.is_dir());

    // Stale Unix socket at `--socket` is still cleaned up and replaced.
    let stale_sock = dir.path().join("stale.sock");
    drop(std::os::unix::net::UnixListener::bind(&stale_sock).unwrap());
    assert!(fs::symlink_metadata(&stale_sock).is_ok());
    let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
    let stale_cfg = DaemonConfig {
        state_dir: PathBuf::new(),
        socket_path: Some(stale_sock.clone()),
        listen_addr: None,
        cache_dir,
        default_upstream: Some("http://127.0.0.1:1".to_string()),
        allowed_upstreams: Vec::new(),
        memory_cache_mb: 8,
        max_disk_cache_mb: DEFAULT_MAX_DISK_CACHE_MB,
        disable_disk_cache: false,
        idle_timeout_secs: 0,
        write_discovery_files: false,
    };
    let handle = tokio::spawn(async move {
        run_daemon(stale_cfg, async move {
            let _ = stop_rx.await;
        })
        .await
    });
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while tokio::net::UnixStream::connect(&stale_sock).await.is_err() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for daemon to bind stale socket"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let _ = stop_tx.send(());
    handle.await.unwrap().unwrap();
    assert!(!stale_sock.exists());
}

#[test]
fn daemon_runtime_info_debug_redacts_secret() {
    let secret = "super-secret-tcp-token-0123456789abcdef";
    let with_secret = DaemonRuntimeInfo {
        pid: 42,
        socket_path: Some("/tmp/daemon.sock".to_string()),
        tcp_addr: Some("http://127.0.0.1:50055".to_string()),
        cache_dir: "/tmp/cache".to_string(),
        stats_path: "/tmp/state/daemon.stats.json".to_string(),
        default_upstream: Some("http://127.0.0.1:8080".to_string()),
        started_unix_secs: 1_700_000_000,
        secret: Some(secret.to_string()),
        wire_version: DAEMON_WIRE_VERSION,
    };
    let compact = format!("{with_secret:?}");
    let pretty = format!("{with_secret:#?}");
    assert!(
        !compact.contains(secret) && !pretty.contains(secret),
        "Debug formatting must never expose plaintext TCP secret: {compact}"
    );
    assert!(
        compact.contains("<redacted>"),
        "Debug formatting should indicate secret is redacted: {compact}"
    );
    assert!(
        compact.contains(&format!("wire_version: {DAEMON_WIRE_VERSION}")),
        "Debug formatting should include wire_version: {compact}"
    );

    let without_secret = DaemonRuntimeInfo {
        secret: None,
        ..with_secret
    };
    assert!(format!("{without_secret:?}").contains("secret: None"));
}

#[test]
fn daemon_runtime_info_deserializes_legacy_without_wire_version_and_always_serializes_it() {
    let legacy_json = serde_json::json!({
        "pid": 4242,
        "socket_path": "/tmp/legacy.sock",
        "tcp_addr": "http://127.0.0.1:50055",
        "cache_dir": "/tmp/cache",
        "stats_path": "/tmp/state/daemon.stats.json",
        "default_upstream": "http://127.0.0.1:8080",
        "started_unix_secs": 1_700_000_123u64,
        "secret": "legacy-secret-token",
    });
    let parsed: DaemonRuntimeInfo = serde_json::from_value(legacy_json).unwrap();
    assert_eq!(parsed.wire_version, 0);
    assert_ne!(parsed.wire_version, DAEMON_WIRE_VERSION);
    assert_eq!(parsed.pid, 4242);
    assert_eq!(parsed.socket_path.as_deref(), Some("/tmp/legacy.sock"));
    assert_eq!(parsed.tcp_addr.as_deref(), Some("http://127.0.0.1:50055"));
    assert_eq!(parsed.cache_dir, "/tmp/cache");
    assert_eq!(parsed.stats_path, "/tmp/state/daemon.stats.json");
    assert_eq!(
        parsed.default_upstream.as_deref(),
        Some("http://127.0.0.1:8080")
    );
    assert_eq!(parsed.started_unix_secs, 1_700_000_123);
    assert_eq!(parsed.secret.as_deref(), Some("legacy-secret-token"));

    // Both `wire_version: 0` and `DAEMON_WIRE_VERSION` must serialize `"wire_version"` explicitly.
    let zero_serialized: serde_json::Value =
        serde_json::from_slice(&serde_json::to_vec(&parsed).unwrap()).unwrap();
    assert_eq!(
        zero_serialized.get("wire_version"),
        Some(&serde_json::json!(0))
    );

    let current = DaemonRuntimeInfo {
        wire_version: DAEMON_WIRE_VERSION,
        ..parsed
    };
    let current_serialized: serde_json::Value =
        serde_json::from_slice(&serde_json::to_vec(&current).unwrap()).unwrap();
    assert_eq!(
        current_serialized.get("wire_version"),
        Some(&serde_json::json!(DAEMON_WIRE_VERSION))
    );
}

#[cfg(unix)]
#[test]
fn create_private_dir_all_and_ensure_private_dir_do_not_chmod_symlink_target() {
    use std::os::unix::fs::{PermissionsExt, symlink};

    let dir = tempfile::tempdir().unwrap();
    let target = dir.path().join("target_dir");
    fs::create_dir(&target).unwrap();
    fs::set_permissions(&target, fs::Permissions::from_mode(0o755)).unwrap();

    let link = dir.path().join("link_dir");
    symlink(&target, &link).unwrap();

    // `create_private_dir_all` leaves existing symlinked parents (such as `/tmp` on macOS)
    // untouched, while `ensure_private_dir` rejects them without changing the target's mode
    // even when a trailing slash is present.
    let link_slash = dir.path().join("link_dir/");
    create_private_dir_all(&link).unwrap();
    create_private_dir_all(&link_slash).unwrap();
    assert_eq!(
        fs::metadata(&target).unwrap().permissions().mode() & 0o777,
        0o755
    );
    for path in [&link, &link_slash] {
        let err = ensure_private_dir(path).unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::PermissionDenied);
        assert_eq!(
            fs::metadata(&target).unwrap().permissions().mode() & 0o777,
            0o755,
            "ensure_private_dir must never chmod a symlink target"
        );
    }

    // Even when a symlink points to an owned `0700` directory, a trailing slash must not let
    // `verify_private_dir` / `ensure_private_dir` resolve through the symlink.
    let private_target = dir.path().join("private_target_dir");
    fs::create_dir(&private_target).unwrap();
    fs::set_permissions(&private_target, fs::Permissions::from_mode(0o700)).unwrap();
    let private_link = dir.path().join("private_link_dir");
    symlink(&private_target, &private_link).unwrap();
    let private_link_slash = dir.path().join("private_link_dir/");
    for path in [&private_link, &private_link_slash] {
        let err = ensure_private_dir(path).unwrap_err();
        assert_eq!(
            err.kind(),
            std::io::ErrorKind::PermissionDenied,
            "ensure_private_dir must reject symlink even with trailing slash: {}",
            path.display()
        );
    }

    // Trailing slash on a newly created private dir still creates and secures it.
    let new_dir = dir.path().join("fresh_private/");
    ensure_private_dir(&new_dir).unwrap();
    assert_eq!(
        fs::symlink_metadata(dir.path().join("fresh_private"))
            .unwrap()
            .permissions()
            .mode()
            & 0o777,
        0o700
    );
}

#[tokio::test]
async fn daemon_server_enforces_wire_version_negotiation_and_publishes_runtime_version() {
    let upstream_url = spawn_empty_tree_upstream().await;
    let dir = tempfile::tempdir().unwrap();
    let state_dir = dir.path().join("state");
    let cache_dir = dir.path().join("cache");
    let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
    let cfg = DaemonConfig {
        state_dir: state_dir.clone(),
        socket_path: None,
        listen_addr: Some("127.0.0.1:0".parse().unwrap()),
        cache_dir,
        default_upstream: Some(upstream_url),
        allowed_upstreams: Vec::new(),
        memory_cache_mb: 8,
        max_disk_cache_mb: 0,
        disable_disk_cache: false,
        idle_timeout_secs: 0,
        write_discovery_files: true,
    };
    let handle = tokio::spawn(async move {
        run_daemon(cfg, async move {
            let _ = stop_rx.await;
        })
        .await
    });

    let info_path = state_dir.join("daemon.json");
    let info: DaemonRuntimeInfo = loop {
        if let Ok(raw) = fs::read(&info_path)
            && let Ok(parsed) = serde_json::from_slice(&raw)
        {
            break parsed;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    };
    assert_eq!(
        info.wire_version, DAEMON_WIRE_VERSION,
        "daemon.json must record current wire_version"
    );

    let secret = info.secret.expect("TCP secret present");
    let channel = Endpoint::from_shared(info.tcp_addr.unwrap())
        .unwrap()
        .connect()
        .await
        .unwrap();
    let mut client = BackendServiceClient::new(channel.clone());
    let empty_tree_req = || ReadTreeRequest {
        project_id: "repo".to_string(),
        path: String::new(),
        tree_id: EMPTY_TREE_ID_BYTES.to_vec(),
        page_size: 0,
        page_token: String::new(),
    };

    // Matching wire version succeeds.
    let mut ok_req = Request::new(empty_tree_req());
    ok_req
        .metadata_mut()
        .insert(DAEMON_SECRET_HEADER, secret.parse().unwrap());
    ok_req.metadata_mut().insert(
        DAEMON_WIRE_VERSION_HEADER,
        DAEMON_WIRE_VERSION_STR.parse().unwrap(),
    );
    assert_eq!(
        client.read_tree(ok_req).await.unwrap().into_inner().tree_id,
        EMPTY_TREE_ID_BYTES
    );

    // Missing wire version is allowed for unversioned health probes and direct callers.
    let mut compat_req = Request::new(empty_tree_req());
    compat_req
        .metadata_mut()
        .insert(DAEMON_SECRET_HEADER, secret.parse().unwrap());
    assert_eq!(
        client
            .read_tree(compat_req)
            .await
            .unwrap()
            .into_inner()
            .tree_id,
        EMPTY_TREE_ID_BYTES
    );

    // Mismatched wire version fails with FAILED_PRECONDITION and restart guidance.
    let mut bad_req = Request::new(empty_tree_req());
    bad_req
        .metadata_mut()
        .insert(DAEMON_SECRET_HEADER, secret.parse().unwrap());
    bad_req
        .metadata_mut()
        .insert(DAEMON_WIRE_VERSION_HEADER, "99".parse().unwrap());
    let err = client.read_tree(bad_req).await.unwrap_err();
    assert_eq!(err.code(), Code::FailedPrecondition);
    assert!(
        err.message().contains("jj server daemon stop"),
        "unexpected mismatch error: {err}"
    );

    // Duplicate wire-version headers fail with FAILED_PRECONDITION.
    let mut dup_req = Request::new(empty_tree_req());
    dup_req
        .metadata_mut()
        .insert(DAEMON_SECRET_HEADER, secret.parse().unwrap());
    dup_req.metadata_mut().append(
        DAEMON_WIRE_VERSION_HEADER,
        DAEMON_WIRE_VERSION_STR.parse().unwrap(),
    );
    dup_req.metadata_mut().append(
        DAEMON_WIRE_VERSION_HEADER,
        DAEMON_WIRE_VERSION_STR.parse().unwrap(),
    );
    let dup_err = client.read_tree(dup_req).await.unwrap_err();
    assert_eq!(dup_err.code(), Code::FailedPrecondition);

    // Health probe also enforces mismatched header while allowing omitted header.
    let mut health = tonic_health::pb::health_client::HealthClient::new(channel);
    let mut bad_health = Request::new(tonic_health::pb::HealthCheckRequest {
        service: String::new(),
    });
    bad_health
        .metadata_mut()
        .insert(DAEMON_SECRET_HEADER, secret.parse().unwrap());
    bad_health
        .metadata_mut()
        .insert(DAEMON_WIRE_VERSION_HEADER, "42".parse().unwrap());
    assert_eq!(
        health.check(bad_health).await.unwrap_err().code(),
        Code::FailedPrecondition
    );

    let mut unversioned_health = Request::new(tonic_health::pb::HealthCheckRequest {
        service: String::new(),
    });
    unversioned_health
        .metadata_mut()
        .insert(DAEMON_SECRET_HEADER, secret.parse().unwrap());
    assert!(health.check(unversioned_health).await.is_ok());

    let _ = stop_tx.send(());
    handle.await.unwrap().unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn run_daemon_canonicalizes_socket_parent_and_rejects_overlong_socket_path() {
    use std::os::unix::fs::{PermissionsExt, symlink};

    let dir = tempfile::tempdir().unwrap();
    let real_base = dir.path().join("real_base");
    let state_dir = real_base.join("state");
    fs::create_dir_all(&state_dir).unwrap();
    fs::set_permissions(&state_dir, fs::Permissions::from_mode(0o700)).unwrap();

    // Symlinked ancestor directory (`alias/state` -> `real_base/state`), while `state` itself
    // is a real 0700 directory.
    let alias = dir.path().join("alias");
    symlink(&real_base, &alias).unwrap();
    let aliased_state = alias.join("state");
    let aliased_sock = aliased_state.join("daemon.sock");

    let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
    let cfg = DaemonConfig {
        state_dir: aliased_state.clone(),
        socket_path: Some(aliased_sock),
        listen_addr: None,
        cache_dir: dir.path().join("cache"),
        default_upstream: None,
        allowed_upstreams: Vec::new(),
        memory_cache_mb: 8,
        max_disk_cache_mb: 0,
        disable_disk_cache: false,
        idle_timeout_secs: 0,
        write_discovery_files: true,
    };
    let handle = tokio::spawn(async move {
        run_daemon(cfg, async move {
            let _ = stop_rx.await;
        })
        .await
    });

    let info_path = aliased_state.join("daemon.json");
    let info: DaemonRuntimeInfo = loop {
        if let Ok(raw) = fs::read(&info_path)
            && let Ok(parsed) = serde_json::from_slice(&raw)
        {
            break parsed;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    };
    let expected_canonical_sock = fs::canonicalize(&state_dir).unwrap().join("daemon.sock");
    assert_eq!(
        info.socket_path.as_deref(),
        Some(expected_canonical_sock.to_string_lossy().as_ref()),
        "daemon.json should publish canonicalized Unix socket path"
    );
    let _ = stop_tx.send(());
    handle.await.unwrap().unwrap();

    // Overlong socket path must fail fast with actionable env var guidance.
    let long_dir = dir
        .path()
        .join("x".repeat(jj_server_common::MAX_UNIX_SOCKET_PATH_BYTES));
    let long_sock = long_dir.join("daemon.sock");
    let bad_cfg = DaemonConfig {
        state_dir: PathBuf::new(),
        socket_path: Some(long_sock),
        listen_addr: None,
        cache_dir: dir.path().join("cache2"),
        default_upstream: None,
        allowed_upstreams: Vec::new(),
        memory_cache_mb: 8,
        max_disk_cache_mb: 0,
        disable_disk_cache: false,
        idle_timeout_secs: 0,
        write_discovery_files: false,
    };
    let err = run_daemon(bad_cfg, std::future::pending())
        .await
        .unwrap_err();
    assert!(
        err.to_string().contains("JJ_SERVER_DAEMON_SOCKET"),
        "overlong socket path error should guide user to JJ_SERVER_DAEMON_SOCKET: {err}"
    );
    assert!(
        !long_dir.exists(),
        "fast-fail validation should reject overlong path before creating missing parent dirs"
    );
}

#[tokio::test]
async fn ram_only_daemon_never_creates_cache_dir_and_preserves_l1_isolation_and_oversized_streaming()
 {
    use std::collections::HashMap;
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use futures::StreamExt as _;
    use jj_server_common::backend::backend_service_server::BackendService;
    use jj_server_common::backend::*;
    use sha1::{Digest as _, Sha1};

    fn git_blob_id(content: &[u8]) -> Vec<u8> {
        let mut hasher = Sha1::new();
        hasher.update(format!("blob {}\0", content.len()).as_bytes());
        hasher.update(content);
        hasher.finalize().to_vec()
    }

    #[derive(Default)]
    struct RamOnlyMockState {
        files: HashMap<Vec<u8>, Vec<u8>>,
        trees: HashMap<Vec<u8>, ReadTreeResponse>,
        read_tree_calls: AtomicUsize,
        read_file_calls: AtomicUsize,
        write_file_calls: AtomicUsize,
        write_file_stream_calls: AtomicUsize,
        read_commit_calls: AtomicUsize,
    }

    #[derive(Clone, Default)]
    struct RamOnlyMockUpstream {
        state: Arc<Mutex<RamOnlyMockState>>,
    }

    fn unimpl<T>() -> Result<tonic::Response<T>, tonic::Status> {
        Err(tonic::Status::unimplemented("unused"))
    }

    #[tonic::async_trait]
    impl BackendService for RamOnlyMockUpstream {
        async fn register_project(
            &self,
            _: Request<RegisterProjectRequest>,
        ) -> Result<tonic::Response<RegisterProjectResponse>, tonic::Status> {
            unimpl()
        }
        async fn register_repository(
            &self,
            _: Request<RegisterRepositoryRequest>,
        ) -> Result<tonic::Response<RegisterRepositoryResponse>, tonic::Status> {
            unimpl()
        }
        async fn delete_repository(
            &self,
            _: Request<DeleteRepositoryRequest>,
        ) -> Result<tonic::Response<DeleteRepositoryResponse>, tonic::Status> {
            unimpl()
        }
        async fn read_commit(
            &self,
            request: Request<ReadCommitRequest>,
        ) -> Result<tonic::Response<ReadCommitResponse>, tonic::Status> {
            let auth = request
                .metadata()
                .get("authorization")
                .and_then(|v| v.to_str().ok())
                .unwrap_or("anon")
                .to_string();
            let commit_id = request.into_inner().commit_id;
            self.state
                .lock()
                .unwrap()
                .read_commit_calls
                .fetch_add(1, Ordering::SeqCst);
            Ok(tonic::Response::new(ReadCommitResponse {
                commit: Some(Commit {
                    commit_id,
                    change_id: vec![0x22; 16],
                    parent_commit_ids: vec![jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec()],
                    root_tree_id: vec![EMPTY_TREE_ID_BYTES.to_vec()],
                    description: format!("commit-for-{auth}"),
                    ..Default::default()
                }),
            }))
        }
        async fn write_commit(
            &self,
            _: Request<WriteCommitRequest>,
        ) -> Result<tonic::Response<WriteCommitResponse>, tonic::Status> {
            unimpl()
        }
        async fn list_commits(
            &self,
            _: Request<ListCommitsRequest>,
        ) -> Result<tonic::Response<ListCommitsResponse>, tonic::Status> {
            unimpl()
        }
        async fn resolve_commit_prefix(
            &self,
            _: Request<ResolveCommitPrefixRequest>,
        ) -> Result<tonic::Response<ResolveCommitPrefixResponse>, tonic::Status> {
            unimpl()
        }
        async fn resolve_change_prefix(
            &self,
            _: Request<ResolveChangePrefixRequest>,
        ) -> Result<tonic::Response<ResolveChangePrefixResponse>, tonic::Status> {
            unimpl()
        }
        async fn read_tree(
            &self,
            request: Request<ReadTreeRequest>,
        ) -> Result<tonic::Response<ReadTreeResponse>, tonic::Status> {
            let tree_id = request.into_inner().tree_id;
            let guard = self.state.lock().unwrap();
            guard.read_tree_calls.fetch_add(1, Ordering::SeqCst);
            let tree = guard
                .trees
                .get(&tree_id)
                .cloned()
                .ok_or_else(|| tonic::Status::not_found("tree not found"))?;
            Ok(tonic::Response::new(tree))
        }
        async fn write_tree(
            &self,
            _: Request<WriteTreeRequest>,
        ) -> Result<tonic::Response<WriteTreeResponse>, tonic::Status> {
            unimpl()
        }
        type ReadFileStream = Pin<
            Box<
                dyn futures::Stream<Item = Result<ReadFileResponse, tonic::Status>>
                    + Send
                    + 'static,
            >,
        >;
        async fn read_file(
            &self,
            request: Request<ReadFileRequest>,
        ) -> Result<tonic::Response<Self::ReadFileStream>, tonic::Status> {
            let file_id = request.into_inner().file_id;
            let bytes = {
                let guard = self.state.lock().unwrap();
                guard.read_file_calls.fetch_add(1, Ordering::SeqCst);
                guard
                    .files
                    .get(&file_id)
                    .cloned()
                    .ok_or_else(|| tonic::Status::not_found("file not found"))?
            };
            let frames: Vec<Result<ReadFileResponse, tonic::Status>> = bytes
                .chunks(crate::cache::CACHE_STREAM_CHUNK_BYTES)
                .map(|c| Ok(ReadFileResponse { chunk: c.to_vec() }))
                .collect();
            Ok(tonic::Response::new(Box::pin(futures::stream::iter(
                frames,
            ))))
        }
        async fn write_file(
            &self,
            request: Request<WriteFileRequest>,
        ) -> Result<tonic::Response<WriteFileResponse>, tonic::Status> {
            let content = request.into_inner().content;
            let id = git_blob_id(&content);
            let mut guard = self.state.lock().unwrap();
            guard.write_file_calls.fetch_add(1, Ordering::SeqCst);
            guard.files.insert(id.clone(), content);
            Ok(tonic::Response::new(WriteFileResponse { file_id: id }))
        }
        async fn write_file_stream(
            &self,
            request: Request<tonic::Streaming<WriteFileChunk>>,
        ) -> Result<tonic::Response<WriteFileResponse>, tonic::Status> {
            let mut stream = request.into_inner();
            let mut content = Vec::new();
            while let Some(chunk) = stream.next().await {
                content.extend_from_slice(&chunk?.chunk);
            }
            let id = git_blob_id(&content);
            let mut guard = self.state.lock().unwrap();
            guard.write_file_stream_calls.fetch_add(1, Ordering::SeqCst);
            guard.files.insert(id.clone(), content);
            Ok(tonic::Response::new(WriteFileResponse { file_id: id }))
        }
        async fn read_symlink(
            &self,
            _: Request<ReadSymlinkRequest>,
        ) -> Result<tonic::Response<ReadSymlinkResponse>, tonic::Status> {
            unimpl()
        }
        async fn write_symlink(
            &self,
            _: Request<WriteSymlinkRequest>,
        ) -> Result<tonic::Response<WriteSymlinkResponse>, tonic::Status> {
            unimpl()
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

    let mock = RamOnlyMockUpstream::default();
    let tree_id = vec![0x42; 20];
    mock.state.lock().unwrap().trees.insert(
        tree_id.clone(),
        ReadTreeResponse {
            tree_id: tree_id.clone(),
            entries: vec![TreeEntry {
                name: "hello.txt".to_string(),
                value: None,
            }],
            next_page_token: String::new(),
        },
    );

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let upstream_url = format!("http://{}", listener.local_addr().unwrap());
    let incoming =
        tonic::transport::server::TcpIncoming::from_listener(listener, true, None).unwrap();
    tokio::spawn(
        Server::builder()
            .add_service(
                BackendServiceServer::new(mock.clone())
                    .max_decoding_message_size(MAX_GRPC_MESSAGE_BYTES)
                    .max_encoding_message_size(MAX_GRPC_MESSAGE_BYTES),
            )
            .serve_with_incoming(incoming),
    );

    let dir = tempfile::tempdir().unwrap();
    let state_dir = dir.path().join("state");
    let forbidden_parent = dir.path().join("must_not_exist");
    let nonexistent_cache_dir = forbidden_parent.join("nested_cache");
    let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();

    let cfg = DaemonConfig {
        state_dir: state_dir.clone(),
        socket_path: None,
        listen_addr: Some("127.0.0.1:0".parse().unwrap()),
        cache_dir: nonexistent_cache_dir.clone(),
        default_upstream: Some(upstream_url),
        allowed_upstreams: Vec::new(),
        memory_cache_mb: 16,
        max_disk_cache_mb: DEFAULT_MAX_DISK_CACHE_MB,
        disable_disk_cache: true,
        idle_timeout_secs: 0,
        write_discovery_files: true,
    };
    let handle = tokio::spawn(async move {
        run_daemon(cfg, async move {
            let _ = stop_rx.await;
        })
        .await
    });

    let info_path = state_dir.join("daemon.json");
    let stats_path = state_dir.join("daemon.stats.json");
    let info: DaemonRuntimeInfo = loop {
        if let Ok(raw) = fs::read(&info_path)
            && let Ok(parsed) = serde_json::from_slice(&raw)
        {
            break parsed;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    };
    assert!(
        info.cache_dir.is_empty(),
        "RAM-only daemon.json must record empty cache_dir, got {:?}",
        info.cache_dir
    );
    assert!(
        !forbidden_parent.exists() && !nonexistent_cache_dir.exists(),
        "RAM-only startup must never create cache_dir"
    );

    let secret = info.secret.expect("TCP secret present");
    let channel = Endpoint::from_shared(info.tcp_addr.unwrap())
        .unwrap()
        .connect()
        .await
        .unwrap();
    let mut client = BackendServiceClient::new(channel)
        .max_decoding_message_size(MAX_GRPC_MESSAGE_BYTES)
        .max_encoding_message_size(MAX_GRPC_MESSAGE_BYTES);

    fn make_req<T>(secret: &str, msg: T, auth: &str) -> Request<T> {
        let mut req = Request::new(msg);
        req.metadata_mut()
            .insert(DAEMON_SECRET_HEADER, secret.parse().unwrap());
        req.metadata_mut()
            .insert("authorization", auth.parse().unwrap());
        req
    }

    // 1. ReadTree: cold miss for caller A, warm L1 hit for caller A, isolated miss for caller B.
    let tree_req = || ReadTreeRequest {
        project_id: "proj".to_string(),
        path: String::new(),
        tree_id: tree_id.clone(),
        page_size: 0,
        page_token: String::new(),
    };
    let resp_a1 = client
        .read_tree(make_req(&secret, tree_req(), "Bearer user-a"))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(resp_a1.entries.len(), 1);
    let resp_a2 = client
        .read_tree(make_req(&secret, tree_req(), "Bearer user-a"))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(resp_a2.entries.len(), 1);
    assert_eq!(
        mock.state
            .lock()
            .unwrap()
            .read_tree_calls
            .load(Ordering::SeqCst),
        1,
        "second ReadTree for same caller must hit L1 RAM"
    );
    client
        .read_tree(make_req(&secret, tree_req(), "Bearer user-b"))
        .await
        .unwrap();
    assert_eq!(
        mock.state
            .lock()
            .unwrap()
            .read_tree_calls
            .load(Ordering::SeqCst),
        2,
        "different caller auth must not bypass scope isolation in RAM-only mode"
    );

    // 2. WriteFile + ReadFile: L1 write-through hits for caller A, misses for caller B.
    let small_blob = b"hello ram-only daemon".to_vec();
    let small_id = client
        .write_file(make_req(
            &secret,
            WriteFileRequest {
                project_id: "proj".to_string(),
                path: "hello.txt".to_string(),
                content: small_blob.clone(),
            },
            "Bearer user-a",
        ))
        .await
        .unwrap()
        .into_inner()
        .file_id;
    let read_small_a: Vec<u8> = client
        .read_file(make_req(
            &secret,
            ReadFileRequest {
                project_id: "proj".to_string(),
                path: String::new(),
                file_id: small_id.clone(),
                offset: 0,
                max_bytes: 0,
            },
            "Bearer user-a",
        ))
        .await
        .unwrap()
        .into_inner()
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .flat_map(|f| f.unwrap().chunk)
        .collect();
    assert_eq!(read_small_a, small_blob);
    assert_eq!(
        mock.state
            .lock()
            .unwrap()
            .read_file_calls
            .load(Ordering::SeqCst),
        0,
        "WriteFile must populate L1 RAM for caller A"
    );
    let read_small_b: Vec<u8> = client
        .read_file(make_req(
            &secret,
            ReadFileRequest {
                project_id: "proj".to_string(),
                path: String::new(),
                file_id: small_id.clone(),
                offset: 0,
                max_bytes: 0,
            },
            "Bearer user-b",
        ))
        .await
        .unwrap()
        .into_inner()
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .flat_map(|f| f.unwrap().chunk)
        .collect();
    assert_eq!(read_small_b, small_blob);
    assert_eq!(
        mock.state
            .lock()
            .unwrap()
            .read_file_calls
            .load(Ordering::SeqCst),
        1,
        "caller B must miss L1 RAM and fetch from upstream until authorized"
    );

    // 3. WriteFileStream (small blob) -> L1 hit on ReadFile.
    let streamed_small = vec![0x3c; 128 * 1024];
    let stream_frames: Vec<WriteFileChunk> = streamed_small
        .chunks(crate::cache::CACHE_STREAM_CHUNK_BYTES)
        .enumerate()
        .map(|(i, c)| WriteFileChunk {
            project_id: if i == 0 {
                "proj".to_string()
            } else {
                String::new()
            },
            path: if i == 0 {
                "stream.bin".to_string()
            } else {
                String::new()
            },
            chunk: c.to_vec(),
            total_size: (i == 0).then_some(streamed_small.len() as u64),
            expected_file_id: None,
        })
        .collect();
    let streamed_small_id = client
        .write_file_stream(make_req(
            &secret,
            futures::stream::iter(stream_frames),
            "Bearer user-a",
        ))
        .await
        .unwrap()
        .into_inner()
        .file_id;
    let read_streamed: Vec<u8> = client
        .read_file(make_req(
            &secret,
            ReadFileRequest {
                project_id: "proj".to_string(),
                path: String::new(),
                file_id: streamed_small_id,
                offset: 0,
                max_bytes: 0,
            },
            "Bearer user-a",
        ))
        .await
        .unwrap()
        .into_inner()
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .flat_map(|f| f.unwrap().chunk)
        .collect();
    assert_eq!(read_streamed, streamed_small);
    assert_eq!(
        mock.state
            .lock()
            .unwrap()
            .read_file_calls
            .load(Ordering::SeqCst),
        1,
        "small WriteFileStream must write-through to L1 RAM"
    );

    // 4. Oversized (> 4 MiB) blob streams pass-through on both WriteFileStream and ReadFile
    //    without creating any disk cache or staging files.
    let oversized: Vec<u8> = (0..(crate::cache::MAX_L1_OBJECT_BYTES + 128 * 1024))
        .map(|i| (i % 251) as u8)
        .collect();
    let oversized_frames: Vec<WriteFileChunk> = oversized
        .chunks(crate::cache::CACHE_STREAM_CHUNK_BYTES)
        .enumerate()
        .map(|(i, c)| WriteFileChunk {
            project_id: if i == 0 {
                "proj".to_string()
            } else {
                String::new()
            },
            path: if i == 0 {
                "big.bin".to_string()
            } else {
                String::new()
            },
            chunk: c.to_vec(),
            total_size: (i == 0).then_some(oversized.len() as u64),
            expected_file_id: None,
        })
        .collect();
    let oversized_id = client
        .write_file_stream(make_req(
            &secret,
            futures::stream::iter(oversized_frames),
            "Bearer user-a",
        ))
        .await
        .unwrap()
        .into_inner()
        .file_id;
    for expected_calls in [2usize, 3usize] {
        let got: Vec<u8> = client
            .read_file(make_req(
                &secret,
                ReadFileRequest {
                    project_id: "proj".to_string(),
                    path: String::new(),
                    file_id: oversized_id.clone(),
                    offset: 0,
                    max_bytes: 0,
                },
                "Bearer user-a",
            ))
            .await
            .unwrap()
            .into_inner()
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .flat_map(|f| f.unwrap().chunk)
            .collect();
        assert_eq!(got, oversized);
        assert_eq!(
            mock.state
                .lock()
                .unwrap()
                .read_file_calls
                .load(Ordering::SeqCst),
            expected_calls,
            "oversized >4 MiB blob must stream pass-through without caching on disk or L1"
        );
    }

    // 5. Scoped ReadCommit caches per caller scope in L1 RAM.
    let commit_req = || ReadCommitRequest {
        project_id: "proj".to_string(),
        commit_id: vec![0x88; 20],
    };
    let c_a1 = client
        .read_commit(make_req(&secret, commit_req(), "Bearer user-a"))
        .await
        .unwrap()
        .into_inner()
        .commit
        .unwrap();
    let c_a2 = client
        .read_commit(make_req(&secret, commit_req(), "Bearer user-a"))
        .await
        .unwrap()
        .into_inner()
        .commit
        .unwrap();
    let c_b1 = client
        .read_commit(make_req(&secret, commit_req(), "Bearer user-b"))
        .await
        .unwrap()
        .into_inner()
        .commit
        .unwrap();
    assert_eq!(c_a1.description, "commit-for-Bearer user-a");
    assert_eq!(c_a2.description, "commit-for-Bearer user-a");
    assert_eq!(c_b1.description, "commit-for-Bearer user-b");
    assert_eq!(
        mock.state
            .lock()
            .unwrap()
            .read_commit_calls
            .load(Ordering::SeqCst),
        2
    );

    assert!(
        !forbidden_parent.exists() && !nonexistent_cache_dir.exists(),
        "RAM-only daemon must never create cache_dir after reads, writes, scope auths, and >4 MiB blobs"
    );

    let _ = stop_tx.send(());
    handle.await.unwrap().unwrap();

    let final_stats: crate::cache::CacheStatsSnapshot =
        serde_json::from_slice(&fs::read(&stats_path).unwrap()).unwrap();
    assert!(
        final_stats.l1_hits >= 4,
        "expected >= 4 L1 hits in RAM-only mode, got {final_stats:?}"
    );
    assert_eq!(final_stats.l2_hits, 0);
    assert_eq!(final_stats.l2_write_errors, 0);
    assert_eq!(final_stats.l2_evicted_objects, 0);
    assert!(
        !forbidden_parent.exists() && !nonexistent_cache_dir.exists(),
        "RAM-only daemon shutdown must still leave nonexistent cache_dir untouched"
    );
}
