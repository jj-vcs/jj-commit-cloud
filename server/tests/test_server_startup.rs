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

use jj_server_common::backend::backend_service_client::BackendServiceClient;
use jj_server_common::backend::{ReadFileRequest, RegisterRepositoryRequest, WriteFileRequest};
use jj_server_common::op_store::GetOpHeadsRequest;
use jj_server_common::op_store::op_store_service_client::OpStoreServiceClient;
use jj_server_common::workspace::ListWorkspacesRequest;
use jj_server_common::workspace::workspace_service_client::WorkspaceServiceClient;
use tonic::{Code, Request};
use tonic_health::pb::HealthCheckRequest;
use tonic_health::pb::health_client::HealthClient;

#[tokio::test]
async fn test_server_startup_succeeds() {
    let server = testutils::spawn_server().await;

    let channel = tonic::transport::Endpoint::from_shared(server.url().to_string())
        .expect("The gRPC endpoint URI should be valid")
        .connect()
        .await
        .expect("The gRPC connection to the health service should have succeeded");

    let mut client = HealthClient::new(channel);

    let response = client
        .check(HealthCheckRequest {
            service: "".to_string(),
        })
        .await
        .expect("The gRPC health check request should have succeeded");

    assert_eq!(
        response.into_inner().status(),
        tonic_health::pb::health_check_response::ServingStatus::Serving,
        "Server is not in SERVING state"
    );
}

#[tokio::test]
async fn test_server_bearer_auth_enforces_tokens_while_keeping_health_open() {
    let server = testutils::spawn_server_with_env(
        &[("JJ_SERVER_AUTH_TOKEN", "active-token-1,rotated-token-2")],
        &[],
    )
    .await;

    let channel = tonic::transport::Endpoint::from_shared(server.url().to_string())
        .expect("valid endpoint")
        .connect()
        .await
        .expect("connect succeeded");

    // Kubernetes / Cloud Run readiness probes (both overall and service-scoped) stay open.
    let mut health = HealthClient::new(channel.clone());
    for service in [
        "",
        "jj_server.backend.BackendService",
        "jj_server.op_store.OpStoreService",
        "jj_server.workspace.WorkspaceService",
    ] {
        let health_res = health
            .check(HealthCheckRequest {
                service: service.to_string(),
            })
            .await
            .expect("health check should succeed without auth token");
        assert_eq!(
            health_res.into_inner().status(),
            tonic_health::pb::health_check_response::ServingStatus::Serving,
            "service {service:?} should report SERVING"
        );
    }

    // Unauthenticated BackendService (unary and streaming), OpStoreService, and WorkspaceService calls are rejected.
    let mut backend = BackendServiceClient::new(channel.clone());
    let unauth_err = backend
        .register_repository(Request::new(RegisterRepositoryRequest {
            project_id: "auth-test-proj".to_string(),
            repo_id: None,
            name: None,
            hash_algorithm: 0,
        }))
        .await
        .expect_err("unauthenticated RegisterRepository must fail");
    assert_eq!(unauth_err.code(), Code::Unauthenticated);

    let read_file_unauth_err = backend
        .read_file(Request::new(ReadFileRequest {
            project_id: "auth-test-proj".to_string(),
            file_id: vec![0u8; 20],
            offset: 0,
            max_bytes: 0,
            path: String::new(),
        }))
        .await
        .expect_err("unauthenticated streaming ReadFile must fail");
    assert_eq!(read_file_unauth_err.code(), Code::Unauthenticated);

    let mut workspace = WorkspaceServiceClient::new(channel.clone());
    let ws_unauth_err = workspace
        .list_workspaces(Request::new(ListWorkspacesRequest {
            repo_id: "any".to_string(),
            page_size: 0,
            page_token: String::new(),
        }))
        .await
        .expect_err("unauthenticated ListWorkspaces must fail");
    assert_eq!(ws_unauth_err.code(), Code::Unauthenticated);

    let mut op_store = OpStoreServiceClient::new(channel);
    let mut bad_req = Request::new(GetOpHeadsRequest {
        repo_id: "any".to_string(),
    });
    bad_req
        .metadata_mut()
        .insert("authorization", "Bearer wrong-token".parse().unwrap());
    let bad_err = op_store
        .get_op_heads(bad_req)
        .await
        .expect_err("wrong Bearer token must fail");
    assert_eq!(bad_err.code(), Code::Unauthenticated);

    // Both active and rotated tokens succeed across all three services.
    let mut req1 = Request::new(RegisterRepositoryRequest {
        project_id: "auth-test-proj".to_string(),
        repo_id: None,
        name: None,
        hash_algorithm: 0,
    });
    req1.metadata_mut()
        .insert("authorization", "Bearer active-token-1".parse().unwrap());
    let repo_id = backend
        .register_repository(req1)
        .await
        .expect("primary token should succeed")
        .into_inner()
        .repo_id;

    let mut write_file_req = Request::new(WriteFileRequest {
        project_id: "auth-test-proj".to_string(),
        content: b"hello bearer auth".to_vec(),
        path: String::new(),
    });
    write_file_req
        .metadata_mut()
        .insert("authorization", "Bearer active-token-1".parse().unwrap());
    let file_id = backend
        .write_file(write_file_req)
        .await
        .expect("authenticated WriteFile should succeed")
        .into_inner()
        .file_id;

    let read_existing_unauth_err = backend
        .read_file(Request::new(ReadFileRequest {
            project_id: "auth-test-proj".to_string(),
            file_id: file_id.clone(),
            offset: 0,
            max_bytes: 0,
            path: String::new(),
        }))
        .await
        .expect_err("unauthenticated streaming ReadFile for an existing file must fail");
    assert_eq!(read_existing_unauth_err.code(), Code::Unauthenticated);

    let mut read_file_req = Request::new(ReadFileRequest {
        project_id: "auth-test-proj".to_string(),
        file_id,
        offset: 0,
        max_bytes: 0,
        path: String::new(),
    });
    read_file_req
        .metadata_mut()
        .insert("authorization", "Bearer rotated-token-2".parse().unwrap());
    let mut stream = backend
        .read_file(read_file_req)
        .await
        .expect("authenticated streaming ReadFile should succeed")
        .into_inner();
    let chunk = stream
        .message()
        .await
        .expect("ReadFile stream should not error")
        .expect("ReadFile stream should yield a chunk")
        .chunk;
    assert_eq!(chunk, b"hello bearer auth");

    let mut sha256_req = Request::new(RegisterRepositoryRequest {
        project_id: String::new(),
        repo_id: None,
        name: None,
        hash_algorithm: jj_server_common::backend::HashAlgorithm::Sha256 as i32,
    });
    sha256_req
        .metadata_mut()
        .insert("authorization", "Bearer active-token-1".parse().unwrap());
    let sha256_err = backend
        .register_repository(sha256_req)
        .await
        .expect_err("SHA-256 repository registration must return UNIMPLEMENTED in M1");
    assert_eq!(sha256_err.code(), Code::Unimplemented);
    let mut req2 = Request::new(GetOpHeadsRequest {
        repo_id: repo_id.clone(),
    });
    req2.metadata_mut()
        .insert("authorization", "Bearer rotated-token-2".parse().unwrap());
    let heads = op_store
        .get_op_heads(req2)
        .await
        .expect("rotated token should succeed")
        .into_inner()
        .op_head_ids;
    assert_eq!(heads.len(), 1);

    let mut req3 = Request::new(ListWorkspacesRequest {
        repo_id,
        page_size: 0,
        page_token: String::new(),
    });
    req3.metadata_mut()
        .insert("authorization", "Bearer active-token-1".parse().unwrap());
    let ws_list = workspace
        .list_workspaces(req3)
        .await
        .expect("authenticated ListWorkspaces should succeed")
        .into_inner()
        .workspaces;
    assert!(ws_list.is_empty());
}

fn run_server_cli(env_vars: &[(&str, &str)], args: &[&str]) -> std::process::Output {
    use std::io::Read as _;
    use std::process::Stdio;
    use std::time::{Duration, Instant};

    let mut cmd = std::process::Command::new(testutils::server_binary_path());
    for var in testutils::SANITIZED_SERVER_ENV_VARS {
        cmd.env_remove(var);
    }
    for (k, v) in env_vars {
        cmd.env(k, v);
    }
    let mut child = cmd
        .args(args)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("jj-server binary should spawn");
    let mut child_stdout = child.stdout.take().expect("piped stdout");
    let mut child_stderr = child.stderr.take().expect("piped stderr");
    let out_handle = std::thread::spawn(move || {
        let mut buf = Vec::new();
        let _ = child_stdout.read_to_end(&mut buf);
        buf
    });
    let err_handle = std::thread::spawn(move || {
        let mut buf = Vec::new();
        let _ = child_stderr.read_to_end(&mut buf);
        buf
    });
    let deadline = Instant::now() + Duration::from_secs(10);
    let status = loop {
        if let Some(status) = child.try_wait().expect("try_wait failed") {
            break status;
        }
        if Instant::now() >= deadline {
            let _ = child.kill();
            let _ = child.wait();
            panic!("jj-server {args:?} did not exit within 10s (unexpectedly started serving)");
        }
        std::thread::sleep(Duration::from_millis(20));
    };
    std::process::Output {
        status,
        stdout: out_handle.join().unwrap_or_default(),
        stderr: err_handle.join().unwrap_or_default(),
    }
}

#[test]
fn test_server_spanner_refuses_to_start_without_explicit_blob_store() {
    let db_arg = "--spanner-database=projects/p/instances/i/databases/d";

    let out = run_server_cli(&[], &["--port=0", "--store-type=spanner", db_arg]);
    assert!(
        !out.status.success(),
        "spanner without blob store must fail at startup"
    );
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.contains("requires an explicit blob store"),
        "unexpected stderr: {stderr}"
    );

    // Empty env var placeholders must not bypass the durable blob store requirement.
    let out_empty_env = run_server_cli(
        &[("GCS_BUCKET", ""), ("BLOB_PATH", "")],
        &["--port=0", "--store-type=spanner", db_arg],
    );
    assert!(!out_empty_env.status.success());

    // `--spanner-emulator` / `SPANNER_EMULATOR` flag is advertised and accepted by the CLI.
    let help = run_server_cli(&[], &["--help"]);
    assert!(help.status.success());
    let help_stdout = String::from_utf8_lossy(&help.stdout);
    assert!(
        help_stdout.contains("--spanner-emulator") && help_stdout.contains("SPANNER_EMULATOR"),
        "--help missing --spanner-emulator / SPANNER_EMULATOR: {help_stdout}"
    );
    let out_emu = run_server_cli(
        &[],
        &[
            "--port=0",
            "--store-type=spanner",
            "--spanner-emulator",
            "--spanner-endpoint=127.0.0.1:9010",
            db_arg,
        ],
    );
    assert!(!out_emu.status.success());
    let emu_stderr = String::from_utf8_lossy(&out_emu.stderr);
    assert!(
        emu_stderr.contains("requires an explicit blob store"),
        "expected startup to parse --spanner-emulator and reach blob-store validation, got: {emu_stderr}"
    );
}

#[tokio::test]
async fn test_server_rejects_oversized_inline_blob_threshold_bytes() {
    let over_cli = run_server_cli(&[], &["--port=0", "--inline-blob-threshold-bytes=4194305"]);
    assert!(
        !over_cli.status.success(),
        "--inline-blob-threshold-bytes above 4 MiB must fail at startup"
    );
    let cli_stderr = String::from_utf8_lossy(&over_cli.stderr);
    assert!(
        cli_stderr.contains("exceeds maximum allowed value"),
        "unexpected stderr: {cli_stderr}"
    );

    let over_env = run_server_cli(
        &[("INLINE_BLOB_THRESHOLD_BYTES", "10485760")],
        &["--port=0"],
    );
    assert!(
        !over_env.status.success(),
        "INLINE_BLOB_THRESHOLD_BYTES above 4 MiB must fail at startup"
    );
    let env_stderr = String::from_utf8_lossy(&over_env.stderr);
    assert!(
        env_stderr.contains("exceeds maximum allowed value"),
        "unexpected stderr: {env_stderr}"
    );

    // Exact 4 MiB boundary is accepted and serves health checks.
    let server =
        testutils::spawn_server_with_args(&["--inline-blob-threshold-bytes=4194304"]).await;
    let channel = tonic::transport::Endpoint::from_shared(server.url().to_string())
        .expect("valid endpoint")
        .connect()
        .await
        .expect("connect to 4 MiB threshold server succeeded");
    let mut health = HealthClient::new(channel);
    let res = health
        .check(HealthCheckRequest {
            service: String::new(),
        })
        .await
        .expect("health check should succeed");
    assert_eq!(
        res.into_inner().status(),
        tonic_health::pb::health_check_response::ServingStatus::Serving
    );
}

#[test]
fn test_server_gcs_and_peer_flags_fail_fast_before_opening_metadata_store() {
    let dir = tempfile::tempdir().unwrap();
    let sqlite_path = dir.path().join("must_not_be_created.db");
    let sqlite_arg = format!("--sqlite-path={}", sqlite_path.display());

    // --blob-store=gcs without --gcs-bucket (or with empty/whitespace GCS_BUCKET) fails fast
    // before touching SQLite or Spanner.
    for env_vars in [
        &[][..],
        &[("GCS_BUCKET", "")][..],
        &[("GCS_BUCKET", "   ")][..],
    ] {
        let out = run_server_cli(
            env_vars,
            &[
                "--port=0",
                "--store-type=sqlite",
                &sqlite_arg,
                "--blob-store=gcs",
            ],
        );
        assert!(
            !out.status.success(),
            "missing/empty --gcs-bucket with --blob-store=gcs must fail (env={env_vars:?})"
        );
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(
            stderr.contains("--gcs-bucket (or GCS_BUCKET) is required"),
            "unexpected stderr: {stderr}"
        );
        assert!(
            !sqlite_path.exists(),
            "SQLite DB should not be created when --gcs-bucket validation fails"
        );
    }

    // Spanner + --blob-store=gcs without --gcs-bucket also fails fast before connecting.
    let spanner_out = run_server_cli(
        &[],
        &[
            "--port=0",
            "--store-type=spanner",
            "--spanner-database=projects/p/instances/i/databases/d",
            "--blob-store=gcs",
        ],
    );
    assert!(!spanner_out.status.success());
    let spanner_stderr = String::from_utf8_lossy(&spanner_out.stderr);
    assert!(
        spanner_stderr.contains("--gcs-bucket (or GCS_BUCKET) is required"),
        "unexpected stderr: {spanner_stderr}"
    );

    // Malformed --gcs-peer-buckets entries (empty LHS or RHS around '=') are rejected.
    for bad_peer in [
        "=",
        "=http://127.0.0.1:4443",
        " =http://127.0.0.1:4443",
        "gs://peer=",
        "gs://peer=   ",
    ] {
        let arg = format!("--gcs-peer-buckets={bad_peer}");
        let out = run_server_cli(&[], &["--port=0", "--store-type=sqlite", &sqlite_arg, &arg]);
        assert!(
            !out.status.success(),
            "malformed --gcs-peer-buckets={bad_peer:?} must be rejected"
        );
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(
            stderr.contains("invalid --gcs-peer-buckets entry"),
            "unexpected stderr for {bad_peer:?}: {stderr}"
        );
        assert!(!sqlite_path.exists());
    }

    // Malformed --local-peer-blob-dirs entries (missing '=', empty LHS, or empty RHS) are rejected.
    for bad_peer in [
        "no-equals",
        "=",
        "=/tmp/dir",
        "  =/tmp/dir",
        "gs://peer=",
        "gs://peer=  ",
    ] {
        let arg = format!("--local-peer-blob-dirs={bad_peer}");
        let out = run_server_cli(&[], &["--port=0", "--store-type=sqlite", &sqlite_arg, &arg]);
        assert!(
            !out.status.success(),
            "malformed --local-peer-blob-dirs={bad_peer:?} must be rejected"
        );
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(
            stderr.contains("invalid --local-peer-blob-dirs entry"),
            "unexpected stderr for {bad_peer:?}: {stderr}"
        );
        assert!(!sqlite_path.exists());
    }

    // Invalid GCS bucket identifiers and endpoints fail fast before opening SQLite/Spanner.
    for bad_args in [
        vec!["--gcs-bucket=INVALID_UPPER"],
        vec!["--gcs-bucket=ab"],
        vec![
            "--gcs-bucket=valid-bucket",
            "--gcs-endpoint=http://remote.example:4443",
        ],
        vec![
            "--gcs-bucket=valid-bucket",
            "--gcs-endpoint=http://127.0.0.1:4443/prefix",
        ],
        vec!["--gcs-peer-buckets=INVALID_PEER"],
        vec!["--gcs-peer-buckets=gs://valid-peer=http://remote.example:4443"],
        vec!["--gcs-endpoint=http://remote.example:4443"],
        vec!["--gcs-bucket=valid-bucket\n"],
        vec!["--gcs-bucket=valid-bucket\r\n"],
        vec!["--gcs-bucket=\tvalid-bucket"],
        vec!["--gcs-peer-buckets=gs://valid-peer\r\n"],
        vec!["--gcs-peer-buckets=gs://valid-peer\n=http://127.0.0.1:4443"],
        vec!["--gcs-peer-buckets=\tgs://valid-peer=http://127.0.0.1:4443"],
    ] {
        let mut cli_args = vec!["--port=0", "--store-type=sqlite", &sqlite_arg];
        cli_args.extend(bad_args.iter().copied());
        let out = run_server_cli(&[], &cli_args);
        assert!(
            !out.status.success(),
            "invalid GCS flags {bad_args:?} must fail fast at startup"
        );
        assert!(
            !sqlite_path.exists(),
            "SQLite DB should not be created when GCS validation fails for {bad_args:?}"
        );
    }

    // Control-character-only or control-padded GCS_BUCKET / GCS_PEER_BUCKETS env vars must fail fast
    // rather than being silently trimmed as unset or accepted.
    for env_vars in [
        &[("GCS_BUCKET", "\r\n")][..],
        &[("GCS_BUCKET", "valid-bucket\n")][..],
        &[("GCS_BUCKET", "\tvalid-bucket")][..],
        &[("GCS_PEER_BUCKETS", "gs://valid-peer\r\n")][..],
        &[(
            "GCS_PEER_BUCKETS",
            "gs://valid-peer\n=http://127.0.0.1:4443",
        )][..],
    ] {
        let out = run_server_cli(env_vars, &["--port=0", "--store-type=sqlite", &sqlite_arg]);
        assert!(
            !out.status.success(),
            "control-char GCS env {env_vars:?} must fail fast at startup"
        );
        assert!(
            !sqlite_path.exists(),
            "SQLite DB should not be created when GCS env validation fails for {env_vars:?}"
        );
    }

    // --blob-store help text documents --gcs-bucket auto-detection and Spanner eligibility.
    let help = run_server_cli(&[], &["--help"]);
    assert!(help.status.success());
    let help_stdout = String::from_utf8_lossy(&help.stdout);
    let blob_store_section = help_stdout
        .split("--blob-store")
        .nth(1)
        .expect("--help should document --blob-store")
        .split("--inline-blob-threshold-bytes")
        .next()
        .unwrap_or("");
    assert!(
        blob_store_section.contains("--gcs-bucket"),
        "--blob-store help text should mention --gcs-bucket: {blob_store_section}"
    );
    assert!(
        help_stdout.contains("--blob-cache-mb") && help_stdout.contains("BLOB_CACHE_MB"),
        "--help missing --blob-cache-mb / BLOB_CACHE_MB: {help_stdout}"
    );
    let fanout_section = help_stdout
        .split("--gcs-async-write-fanout")
        .nth(1)
        .expect("--help should document --gcs-async-write-fanout")
        .split("--auth-token")
        .next()
        .unwrap_or("");
    for expected in [
        "Best-effort",
        "primary bucket",
        "bounded task pool",
        "not retried",
        "restarts",
    ] {
        assert!(
            fanout_section.contains(expected),
            "--gcs-async-write-fanout help text should mention {expected:?}: {fanout_section}"
        );
    }

    // Combining non-zero --blob-cache-mb with --blob-cache-bytes fails fast before opening SQLite.
    let cache_conflict = run_server_cli(
        &[],
        &[
            "--port=0",
            "--store-type=sqlite",
            &sqlite_arg,
            "--blob-cache-mb=64",
            "--blob-cache-bytes=1024",
        ],
    );
    assert!(
        !cache_conflict.status.success(),
        "setting both --blob-cache-mb and --blob-cache-bytes must fail fast"
    );
    assert!(
        !sqlite_path.exists(),
        "SQLite DB should not be created when blob cache flags conflict"
    );
}

#[test]
fn test_server_auth_rejects_empty_tokens_and_hides_env_in_help() {
    let secret = "super-secret-env-token-xyz";
    let help = run_server_cli(&[("JJ_SERVER_AUTH_TOKEN", secret)], &["--help"]);
    assert!(help.status.success());
    let help_stdout = String::from_utf8_lossy(&help.stdout);
    let help_stderr = String::from_utf8_lossy(&help.stderr);
    assert!(
        !help_stdout.contains(secret) && !help_stderr.contains(secret),
        "--help leaked JJ_SERVER_AUTH_TOKEN value"
    );

    for bad_env in ["", " , "] {
        let out = run_server_cli(&[("JJ_SERVER_AUTH_TOKEN", bad_env)], &["--port=0"]);
        assert!(
            !out.status.success(),
            "empty JJ_SERVER_AUTH_TOKEN={bad_env:?} must be rejected"
        );
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(
            stderr.contains("contains no non-empty token"),
            "unexpected stderr: {stderr}"
        );
    }

    for bad_arg in ["--auth-token=", "--auth-token= , "] {
        let out = run_server_cli(&[], &["--port=0", bad_arg]);
        assert!(!out.status.success(), "{bad_arg:?} must be rejected");
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(
            stderr.contains("contains no non-empty token"),
            "unexpected stderr: {stderr}"
        );
    }

    let empty_file_env = run_server_cli(&[("JJ_SERVER_AUTH_TOKEN_FILE", "")], &["--port=0"]);
    assert!(
        !empty_file_env.status.success(),
        "empty JJ_SERVER_AUTH_TOKEN_FILE must be rejected"
    );

    let non_loopback = run_server_cli(&[], &["--host=0.0.0.0", "--port=0"]);
    assert!(
        !non_loopback.status.success(),
        "unauthenticated non-loopback bind must fail closed"
    );
    let non_loopback_stderr = String::from_utf8_lossy(&non_loopback.stderr);
    for expected in [
        "refusing to bind non-loopback",
        "--auth-token-file",
        "JJ_SERVER_AUTH_TOKEN_FILE",
        "--auth-token",
        "JJ_SERVER_AUTH_TOKEN",
        "--allow-unauthenticated",
        "JJ_SERVER_ALLOW_UNAUTHENTICATED=true",
    ] {
        assert!(
            non_loopback_stderr.contains(expected),
            "missing {expected:?} in stderr: {non_loopback_stderr}"
        );
    }

    let allow_unauth_false = run_server_cli(
        &[("JJ_SERVER_ALLOW_UNAUTHENTICATED", "false")],
        &["--host=0.0.0.0", "--port=0"],
    );
    assert!(
        !allow_unauth_false.status.success(),
        "JJ_SERVER_ALLOW_UNAUTHENTICATED=false on 0.0.0.0 must fail closed"
    );
    let allow_unauth_false_stderr = String::from_utf8_lossy(&allow_unauth_false.stderr);
    assert!(
        allow_unauth_false_stderr.contains("refusing to bind non-loopback"),
        "unexpected stderr: {allow_unauth_false_stderr}"
    );

    let allow_unauth_empty = run_server_cli(
        &[("JJ_SERVER_ALLOW_UNAUTHENTICATED", "")],
        &["--host=0.0.0.0", "--port=0"],
    );
    assert!(
        !allow_unauth_empty.status.success(),
        "empty JJ_SERVER_ALLOW_UNAUTHENTICATED on 0.0.0.0 must fail closed"
    );

    let whitespace_tok = run_server_cli(
        &[("JJ_SERVER_AUTH_TOKEN", "Bearer leak-secret-99")],
        &["--port=0"],
    );
    assert!(!whitespace_tok.status.success());
    let ws_stderr = String::from_utf8_lossy(&whitespace_tok.stderr);
    assert!(
        !ws_stderr.contains("leak-secret-99"),
        "startup error must not echo invalid token secret: {ws_stderr}"
    );

    let embedded_hash_tok = run_server_cli(
        &[("JJ_SERVER_AUTH_TOKEN", "K#leak-secret-hash-99")],
        &["--port=0"],
    );
    assert!(!embedded_hash_tok.status.success());
    let hash_stderr = String::from_utf8_lossy(&embedded_hash_tok.stderr);
    assert!(
        !hash_stderr.contains("leak-secret-hash-99"),
        "startup error must not echo embedded-# token secret: {hash_stderr}"
    );
}

struct TempTokenFileGuard(std::path::PathBuf);
impl Drop for TempTokenFileGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

#[tokio::test]
async fn test_server_host_localhost_and_ipv6_and_token_file_inline_comments() {
    let token_guard = TempTokenFileGuard(std::env::temp_dir().join(format!(
        "jj-server-startup-tokens-{}-{}.txt",
        std::process::id(),
        uuid::Uuid::new_v4()
    )));
    std::fs::write(
        &token_guard.0,
        "\u{feff}# primary token\nfile-secret-1, # inline rotation note\n",
    )
    .expect("write token file");

    let file_arg = format!("--auth-token-file={}", token_guard.0.display());
    let server = testutils::spawn_server_with_args(&["--host=localhost", &file_arg]).await;
    drop(token_guard);
    let channel = tonic::transport::Endpoint::from_shared(server.url().to_string())
        .expect("valid endpoint")
        .connect()
        .await
        .expect("connect to localhost listener succeeded");

    let mut backend = BackendServiceClient::new(channel);
    for invalid_header in ["Bearer #", "Bearer # inline rotation note"] {
        let mut req = Request::new(RegisterRepositoryRequest {
            project_id: "auth-file-proj".to_string(),
            repo_id: None,
            name: None,
            hash_algorithm: 0,
        });
        req.metadata_mut()
            .insert("authorization", invalid_header.parse().unwrap());
        let err = backend.register_repository(req).await.unwrap_err();
        assert_eq!(err.code(), Code::Unauthenticated, "{invalid_header}");
    }

    let mut ok_req = Request::new(RegisterRepositoryRequest {
        project_id: "auth-file-proj".to_string(),
        repo_id: None,
        name: None,
        hash_algorithm: 0,
    });
    ok_req
        .metadata_mut()
        .insert("authorization", "Bearer file-secret-1".parse().unwrap());
    backend
        .register_repository(ok_req)
        .await
        .expect("file-secret-1 should succeed");

    if std::net::TcpListener::bind("[::1]:0").is_ok() {
        let v6_server = testutils::spawn_server_with_args(&["--host=::1"]).await;
        let v6_channel = tonic::transport::Endpoint::from_shared(v6_server.url().to_string())
            .expect("valid IPv6 endpoint")
            .connect()
            .await
            .expect("connect to ::1 listener succeeded");
        let mut health = HealthClient::new(v6_channel);
        let res = health
            .check(HealthCheckRequest {
                service: String::new(),
            })
            .await
            .expect("IPv6 health check should succeed");
        assert_eq!(
            res.into_inner().status(),
            tonic_health::pb::health_check_response::ServingStatus::Serving
        );
    }
}

#[tokio::test]
async fn test_server_env_token_file_and_allow_unauthenticated_non_loopback() {
    let token_guard = TempTokenFileGuard(std::env::temp_dir().join(format!(
        "jj-server-env-token-file-{}-{}.txt",
        std::process::id(),
        uuid::Uuid::new_v4()
    )));
    std::fs::write(&token_guard.0, "# env token file\nenv-file-secret-1\n")
        .expect("write env token file");
    let token_path = token_guard.0.to_str().expect("valid UTF-8 temp path");

    let env_file_server =
        testutils::spawn_server_with_env(&[("JJ_SERVER_AUTH_TOKEN_FILE", token_path)], &[]).await;
    drop(token_guard);

    let env_file_channel =
        tonic::transport::Endpoint::from_shared(env_file_server.url().to_string())
            .expect("valid endpoint")
            .connect()
            .await
            .expect("connect to env token file server succeeded");
    let mut env_file_backend = BackendServiceClient::new(env_file_channel);

    let unauth_err = env_file_backend
        .register_repository(Request::new(RegisterRepositoryRequest {
            project_id: "env-token-file-proj".to_string(),
            repo_id: None,
            name: None,
            hash_algorithm: 0,
        }))
        .await
        .expect_err("unauthenticated request must fail when JJ_SERVER_AUTH_TOKEN_FILE is set");
    assert_eq!(unauth_err.code(), Code::Unauthenticated);

    let mut authed_req = Request::new(RegisterRepositoryRequest {
        project_id: "env-token-file-proj".to_string(),
        repo_id: None,
        name: None,
        hash_algorithm: 0,
    });
    authed_req
        .metadata_mut()
        .insert("authorization", "Bearer env-file-secret-1".parse().unwrap());
    env_file_backend
        .register_repository(authed_req)
        .await
        .expect("token loaded via JJ_SERVER_AUTH_TOKEN_FILE should succeed");

    let unauth_remote = testutils::spawn_server_with_env(
        &[("JJ_SERVER_ALLOW_UNAUTHENTICATED", "true")],
        &["--host=0.0.0.0"],
    )
    .await;
    assert!(
        unauth_remote.url().starts_with("http://0.0.0.0:"),
        "expected 0.0.0.0 bind address, got {}",
        unauth_remote.url()
    );
    let connect_url = unauth_remote
        .url()
        .replacen("http://0.0.0.0:", "http://127.0.0.1:", 1);
    let remote_channel = tonic::transport::Endpoint::from_shared(connect_url)
        .expect("valid loopback endpoint for 0.0.0.0 listener")
        .connect()
        .await
        .expect("connect to 0.0.0.0 listener via 127.0.0.1 succeeded");

    let mut health = HealthClient::new(remote_channel.clone());
    let health_res = health
        .check(HealthCheckRequest {
            service: String::new(),
        })
        .await
        .expect("health check on 0.0.0.0 listener should succeed");
    assert_eq!(
        health_res.into_inner().status(),
        tonic_health::pb::health_check_response::ServingStatus::Serving
    );

    let mut remote_backend = BackendServiceClient::new(remote_channel);
    remote_backend
        .register_repository(Request::new(RegisterRepositoryRequest {
            project_id: "unauth-remote-proj".to_string(),
            repo_id: None,
            name: None,
            hash_algorithm: 0,
        }))
        .await
        .expect("unauthenticated RPC should succeed when JJ_SERVER_ALLOW_UNAUTHENTICATED=true");
}

#[tokio::test]
async fn test_server_oidc_and_k8s_auth_flags_validation_and_non_loopback_bind() {
    // `--help` documents private OIDC issuer/audience requirement (without misleading public
    // issuer examples), required K8s TokenReview audience, and actor repo-suffix isolation scope.
    let help = run_server_cli(&[], &["--help"]);
    assert!(help.status.success());
    let help_stdout = String::from_utf8_lossy(&help.stdout);
    assert!(
        !help_stdout.contains("accounts.google.com"),
        "--help must not suggest public multi-tenant issuer accounts.google.com: {help_stdout}"
    );
    assert!(
        help_stdout.contains("private to this deployment"),
        "--help must warn that OIDC issuer and audience must be private to the deployment: {help_stdout}"
    );
    assert!(
        help_stdout.contains("repository-scoped mutations")
            && help_stdout.contains("Content-addressed project object writes"),
        "--help must document actor repo-suffix isolation vs shared content-addressed objects: {help_stdout}"
    );

    // OIDC issuer without audience fails closed.
    let no_aud = run_server_cli(
        &[],
        &["--port=0", "--auth-oidc-issuer=https://idp.ate-system.svc"],
    );
    assert!(!no_aud.status.success());
    assert!(
        String::from_utf8_lossy(&no_aud.stderr).contains("--auth-oidc-audience"),
        "unexpected stderr: {}",
        String::from_utf8_lossy(&no_aud.stderr)
    );

    // OIDC sub-flags without issuer fail closed.
    let no_issuer = run_server_cli(&[], &["--port=0", "--auth-enforce-actor-repo-suffix"]);
    assert!(!no_issuer.status.success());
    assert!(
        String::from_utf8_lossy(&no_issuer.stderr).contains("--auth-oidc-issuer"),
        "unexpected stderr: {}",
        String::from_utf8_lossy(&no_issuer.stderr)
    );

    // K8s TokenReview URL without required audience fails closed (both CLI and env var).
    let no_k8s_aud_cli = run_server_cli(
        &[],
        &[
            "--port=0",
            "--auth-k8s-tokenreview-url=https://kubernetes.default.svc",
        ],
    );
    assert!(
        !no_k8s_aud_cli.status.success(),
        "--auth-k8s-tokenreview-url without --auth-k8s-tokenreview-aud must fail closed"
    );
    let no_k8s_aud_cli_stderr = String::from_utf8_lossy(&no_k8s_aud_cli.stderr);
    assert!(
        no_k8s_aud_cli_stderr.contains("--auth-k8s-tokenreview-aud")
            && no_k8s_aud_cli_stderr.contains("JJ_SERVER_AUTH_K8S_TOKENREVIEW_AUD"),
        "unexpected stderr: {no_k8s_aud_cli_stderr}"
    );

    let no_k8s_aud_env = run_server_cli(
        &[(
            "JJ_SERVER_AUTH_K8S_TOKENREVIEW_URL",
            "https://kubernetes.default.svc",
        )],
        &["--port=0"],
    );
    assert!(
        !no_k8s_aud_env.status.success(),
        "JJ_SERVER_AUTH_K8S_TOKENREVIEW_URL without JJ_SERVER_AUTH_K8S_TOKENREVIEW_AUD must fail closed"
    );
    let no_k8s_aud_env_stderr = String::from_utf8_lossy(&no_k8s_aud_env.stderr);
    assert!(
        no_k8s_aud_env_stderr.contains("--auth-k8s-tokenreview-aud"),
        "unexpected stderr: {no_k8s_aud_env_stderr}"
    );

    // K8s sub-flags without TokenReview URL fail closed.
    let no_k8s_url = run_server_cli(&[], &["--port=0", "--auth-k8s-tokenreview-aud=jj-server"]);
    assert!(!no_k8s_url.status.success());
    assert!(
        String::from_utf8_lossy(&no_k8s_url.stderr).contains("--auth-k8s-tokenreview-url"),
        "unexpected stderr: {}",
        String::from_utf8_lossy(&no_k8s_url.stderr)
    );

    // Empty or whitespace values for any OIDC or K8s auth flag/env must fail closed rather than
    // silently disabling auth or dropping security constraints.
    for (env_var, flag) in [
        ("JJ_SERVER_AUTH_OIDC_ISSUER", "--auth-oidc-issuer"),
        ("JJ_SERVER_AUTH_OIDC_AUDIENCE", "--auth-oidc-audience"),
        ("JJ_SERVER_AUTH_OIDC_JWKS_URI", "--auth-oidc-jwks-uri"),
        ("JJ_SERVER_AUTH_OIDC_CA_CERT", "--auth-oidc-ca-cert"),
        (
            "JJ_SERVER_AUTH_K8S_TOKENREVIEW_URL",
            "--auth-k8s-tokenreview-url",
        ),
        (
            "JJ_SERVER_AUTH_K8S_TOKENREVIEW_AUD",
            "--auth-k8s-tokenreview-aud",
        ),
        ("JJ_SERVER_AUTH_K8S_CA_CERT", "--auth-k8s-ca-cert"),
        (
            "JJ_SERVER_AUTH_K8S_SA_TOKEN_FILE",
            "--auth-k8s-sa-token-file",
        ),
        (
            "JJ_SERVER_AUTH_K8S_ALLOWED_SERVICE_ACCOUNTS",
            "--auth-k8s-allowed-service-accounts",
        ),
    ] {
        for blank in ["", "   "] {
            let env_out = run_server_cli(&[(env_var, blank)], &["--port=0"]);
            assert!(
                !env_out.status.success(),
                "blank env {env_var}={blank:?} must fail closed"
            );
            let cli_arg = format!("{flag}={blank}");
            let cli_out = run_server_cli(&[], &["--port=0", &cli_arg]);
            assert!(
                !cli_out.status.success(),
                "blank CLI {cli_arg:?} must fail closed"
            );
        }
    }

    // OIDC auth satisfies non-loopback `--host=0.0.0.0` bind check without --allow-unauthenticated.
    let server = testutils::spawn_server_with_env(
        &[
            ("JJ_SERVER_AUTH_OIDC_ISSUER", "https://idp.ate-system.svc"),
            ("JJ_SERVER_AUTH_OIDC_AUDIENCE", "jj-server"),
        ],
        &["--host=0.0.0.0"],
    )
    .await;
    let connect_url = server
        .url()
        .replacen("http://0.0.0.0:", "http://127.0.0.1:", 1);
    let channel = tonic::transport::Endpoint::from_shared(connect_url)
        .unwrap()
        .connect()
        .await
        .unwrap();
    let mut health = HealthClient::new(channel.clone());
    assert_eq!(
        health
            .check(HealthCheckRequest {
                service: String::new()
            })
            .await
            .unwrap()
            .into_inner()
            .status(),
        tonic_health::pb::health_check_response::ServingStatus::Serving
    );
    let mut backend = BackendServiceClient::new(channel);
    let err = backend
        .register_repository(Request::new(RegisterRepositoryRequest {
            project_id: "oidc-proj".to_string(),
            repo_id: None,
            name: None,
            hash_algorithm: 0,
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::Unauthenticated);

    // K8s TokenReview with required audience also satisfies non-loopback `--host=0.0.0.0`.
    let k8s_server = testutils::spawn_server_with_env(
        &[
            (
                "JJ_SERVER_AUTH_K8S_TOKENREVIEW_URL",
                "https://kubernetes.default.svc",
            ),
            ("JJ_SERVER_AUTH_K8S_TOKENREVIEW_AUD", "jj-server"),
        ],
        &["--host=0.0.0.0"],
    )
    .await;
    let k8s_connect_url = k8s_server
        .url()
        .replacen("http://0.0.0.0:", "http://127.0.0.1:", 1);
    let k8s_channel = tonic::transport::Endpoint::from_shared(k8s_connect_url)
        .unwrap()
        .connect()
        .await
        .unwrap();
    let mut k8s_health = HealthClient::new(k8s_channel);
    assert_eq!(
        k8s_health
            .check(HealthCheckRequest {
                service: String::new()
            })
            .await
            .unwrap()
            .into_inner()
            .status(),
        tonic_health::pb::health_check_response::ServingStatus::Serving
    );
}

#[test]
fn test_server_postgres_and_s3_startup_guards_and_secret_hiding() {
    // --store-type=postgres without URL fails fast.
    let no_url = run_server_cli(&[], &["--port=0", "--store-type=postgres"]);
    assert!(!no_url.status.success());
    assert!(
        String::from_utf8_lossy(&no_url.stderr).contains("--postgres-url"),
        "unexpected stderr: {}",
        String::from_utf8_lossy(&no_url.stderr)
    );

    // --store-type=postgres with DATABASE_URL but without explicit blob store fails fast.
    let no_blob = run_server_cli(
        &[("DATABASE_URL", "postgres://user:secret@127.0.0.1:5432/db")],
        &["--port=0", "--store-type=postgres"],
    );
    assert!(!no_blob.status.success());
    assert!(
        String::from_utf8_lossy(&no_blob.stderr).contains("requires an explicit blob store"),
        "unexpected stderr: {}",
        String::from_utf8_lossy(&no_blob.stderr)
    );

    // --blob-store=s3 without --s3-bucket fails fast.
    let no_s3_bucket = run_server_cli(&[], &["--port=0", "--blob-store=s3"]);
    assert!(!no_s3_bucket.status.success());
    assert!(
        String::from_utf8_lossy(&no_s3_bucket.stderr).contains("--s3-bucket"),
        "unexpected stderr: {}",
        String::from_utf8_lossy(&no_s3_bucket.stderr)
    );

    // Setting both --gcs-bucket and --s3-bucket without --blob-store fails closed.
    let ambiguous = run_server_cli(
        &[],
        &[
            "--port=0",
            "--gcs-bucket=valid-gcs-bucket",
            "--s3-bucket=valid-s3-bucket",
        ],
    );
    assert!(!ambiguous.status.success());
    assert!(
        String::from_utf8_lossy(&ambiguous.stderr).contains("specify")
            || String::from_utf8_lossy(&ambiguous.stderr).contains("--blob-store"),
        "unexpected stderr: {}",
        String::from_utf8_lossy(&ambiguous.stderr)
    );

    // `--s3-secret-key` and `--s3-session-token` are not exposed as CLI flags to avoid leaking
    // secrets in process listings; only env vars (`S3_SECRET_ACCESS_KEY` / `S3_SESSION_TOKEN`)
    // are accepted.
    for forbidden_flag in ["--s3-secret-key=TOPSECRET", "--s3-session-token=TOPSECRET"] {
        let out = run_server_cli(&[], &["--port=0", forbidden_flag]);
        assert!(
            !out.status.success(),
            "{forbidden_flag} must be rejected as an unknown CLI flag"
        );
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(
            stderr.contains("unexpected argument"),
            "expected clap unexpected argument for {forbidden_flag}, got: {stderr}"
        );
    }

    // Passing `--postgres-url` with an embedded password on CLI argv emits a startup warning
    // advising `POSTGRES_URL` / `DATABASE_URL` without echoing the password.
    let pg_argv_warn = run_server_cli(
        &[],
        &[
            "--port=0",
            "--store-type=postgres",
            "--postgres-url=postgres://alice:PG_ARGV_SECRET@127.0.0.1:5432/jj",
        ],
    );
    assert!(!pg_argv_warn.status.success());
    let pg_warn_out = format!(
        "{}{}",
        String::from_utf8_lossy(&pg_argv_warn.stdout),
        String::from_utf8_lossy(&pg_argv_warn.stderr)
    );
    assert!(
        pg_warn_out.contains("POSTGRES_URL") && pg_warn_out.contains("DATABASE_URL"),
        "expected startup warning advising POSTGRES_URL / DATABASE_URL, got:\n{pg_warn_out}"
    );
    assert!(
        !pg_warn_out.contains("PG_ARGV_SECRET"),
        "startup output must not leak password from --postgres-url:\n{pg_warn_out}"
    );

    // Secrets in POSTGRES_URL / S3_SECRET_ACCESS_KEY never leak into --help output.
    let help = run_server_cli(
        &[
            ("POSTGRES_URL", "postgres://u:pg-super-secret@localhost/db"),
            ("S3_ACCESS_KEY_ID", "ak-super-secret"),
            ("S3_SECRET_ACCESS_KEY", "sk-super-secret"),
            ("S3_SESSION_TOKEN", "st-super-secret"),
        ],
        &["--help"],
    );
    assert!(help.status.success());
    let help_out = format!(
        "{}{}",
        String::from_utf8_lossy(&help.stdout),
        String::from_utf8_lossy(&help.stderr)
    );
    for secret in [
        "pg-super-secret",
        "ak-super-secret",
        "sk-super-secret",
        "st-super-secret",
    ] {
        assert!(
            !help_out.contains(secret),
            "--help leaked secret {secret:?}"
        );
    }

    // Blank --postgres-ca-cert / POSTGRES_CA_CERT fails closed.
    let blank_pg_ca = run_server_cli(&[("POSTGRES_CA_CERT", "   ")], &["--port=0"]);
    assert!(!blank_pg_ca.status.success());

    // --postgres-ca-cert with contradictory sslmode=disable or sslmode=prefer fails closed
    // before dialing and without leaking credentials.
    for bad_mode in ["disable", "prefer"] {
        let pg_url = format!("postgres://u:pg-super-secret@127.0.0.1:5432/db?sslmode={bad_mode}");
        let out = run_server_cli(
            &[("POSTGRES_URL", &pg_url)],
            &[
                "--port=0",
                "--store-type=postgres",
                "--blob-store=memory",
                "--postgres-ca-cert=/nonexistent/ca.pem",
            ],
        );
        assert!(
            !out.status.success(),
            "--postgres-ca-cert with sslmode={bad_mode} must fail closed"
        );
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(
            stderr.contains("--postgres-ca-cert") && stderr.contains(bad_mode),
            "unexpected stderr for sslmode={bad_mode}: {stderr}"
        );
        assert!(
            !stderr.contains("pg-super-secret"),
            "stderr leaked password for sslmode={bad_mode}: {stderr}"
        );
    }

    // --postgres-ca-cert help text documents fail-closed TLS behavior.
    let pg_ca_help_section = help_out
        .split("--postgres-ca-cert")
        .nth(1)
        .expect("--help should document --postgres-ca-cert")
        .split("--blob-path")
        .next()
        .unwrap_or("");
    assert!(
        pg_ca_help_section.contains("verify-full")
            && pg_ca_help_section.contains("sslmode=disable"),
        "--postgres-ca-cert help text should document verify-full default and rejected modes: {pg_ca_help_section}"
    );

    // --s3-location-id and --s3-endpoint help text document explicit override and multi-site
    // endpoint uniqueness requirement when omitted.
    assert!(
        help_out.contains("--s3-location-id")
            && help_out.contains("S3_LOCATION_ID")
            && help_out.contains("globally unique"),
        "--help should document --s3-location-id, S3_LOCATION_ID, and globally unique endpoint requirement: {help_out}"
    );

    // Invalid --s3-location-id / S3_LOCATION_ID values fail fast without leaking secrets or
    // control characters.
    for bad_loc in [
        "s3://site a/jj-blobs",
        "s3://site-a\r\n/jj-blobs",
        "s3://ak:TOPSECRET@site-a/jj-blobs",
        "s3://site-a/jj-blobs?token=TOPSECRET",
    ] {
        let out = run_server_cli(
            &[
                ("S3_BUCKET", "valid-s3-bucket"),
                ("S3_LOCATION_ID", bad_loc),
            ],
            &["--port=0", "--blob-store=s3"],
        );
        assert!(
            !out.status.success(),
            "invalid S3_LOCATION_ID={bad_loc:?} must fail at startup"
        );
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(
            stderr.contains("S3 location_id"),
            "unexpected stderr for S3_LOCATION_ID={bad_loc:?}: {stderr}"
        );
        assert!(
            !stderr.contains("TOPSECRET") && !stderr.contains('\r'),
            "stderr leaked secret or control char for S3_LOCATION_ID={bad_loc:?}: {stderr:?}"
        );
    }

    // Partial explicit S3_* credentials must NOT mix with ambient AWS_* credentials.
    let mixed_creds = run_server_cli(
        &[
            ("S3_BUCKET", "valid-s3-bucket"),
            ("S3_ACCESS_KEY_ID", "explicit-ak"),
            ("AWS_SECRET_ACCESS_KEY", "ambient-sk"),
            ("AWS_SESSION_TOKEN", "ambient-st"),
        ],
        &["--port=0", "--blob-store=s3"],
    );
    assert!(!mixed_creds.status.success());
    let mixed_stderr = String::from_utf8_lossy(&mixed_creds.stderr);
    assert!(
        mixed_stderr.contains("both access_key and secret_key"),
        "expected missing secret_key error without falling back to ambient AWS_SECRET_ACCESS_KEY, got: {mixed_stderr}"
    );

    // Control characters in S3_BUCKET / S3_REGION / credentials are preserved and rejected.
    let bad_bucket_ctrl = run_server_cli(
        &[("S3_BUCKET", "valid-s3-bucket\n")],
        &["--port=0", "--blob-store=s3"],
    );
    assert!(!bad_bucket_ctrl.status.success());

    let bad_region_ctrl = run_server_cli(
        &[
            ("S3_BUCKET", "valid-s3-bucket"),
            ("AWS_REGION", "us-west-2\r\n"),
        ],
        &["--port=0", "--blob-store=s3"],
    );
    assert!(!bad_region_ctrl.status.success());
    let bad_region_ctrl_stderr = String::from_utf8_lossy(&bad_region_ctrl.stderr);
    assert!(
        bad_region_ctrl_stderr.contains("control characters"),
        "unexpected stderr for control-char region: {bad_region_ctrl_stderr}"
    );
    assert!(
        !bad_region_ctrl_stderr.contains('\r'),
        "startup stderr echoed raw carriage return for AWS_REGION: {bad_region_ctrl_stderr:?}"
    );

    // Invalid AWS_DEFAULT_REGION is picked up by the region fallback chain and rejected.
    let bad_default_region = run_server_cli(
        &[
            ("S3_BUCKET", "valid-s3-bucket"),
            ("AWS_DEFAULT_REGION", "INVALID_REGION"),
        ],
        &["--port=0", "--blob-store=s3"],
    );
    assert!(!bad_default_region.status.success());
    assert!(
        String::from_utf8_lossy(&bad_default_region.stderr).contains("invalid S3 region"),
        "unexpected stderr: {}",
        String::from_utf8_lossy(&bad_default_region.stderr)
    );

    // Invalid `--s3-peer-buckets` entries must never echo query strings, fragments, userinfo,
    // or raw control characters to stderr.
    for bad_peer in [
        "peer-a=https://s3.example.com?X-Amz-Signature=TOPSECRET",
        "peer-a:eu-west-1=https://s3.example.com?X-Amz-Signature=TOPSECRET",
        "peer-a=https://s3.example.com#TOPSECRET",
        "peer-a=http://ak:TOPSECRET@s3.example.com",
        "peer-a:eu-west-1=http://ak:TOPSECRET@s3.example.com",
        "peer-a=https://s3.example.com?email=a@b&X-Amz-Signature=TOPSECRET",
        "http://ak:TOPSECRET=1@s3.example.com",
        "alice:my-secret-pw=1@s3.example.com",
        "peer-a=https://s3.example.com\r\n?X-Amz-Signature=TOPSECRET",
    ] {
        let arg = format!("--s3-peer-buckets={bad_peer}");
        let out = run_server_cli(&[], &["--port=0", &arg]);
        assert!(
            !out.status.success(),
            "invalid --s3-peer-buckets={bad_peer:?} must fail at startup"
        );
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(
            stderr.contains("invalid --s3-peer-buckets entry"),
            "unexpected stderr for {bad_peer:?}: {stderr}"
        );
        assert!(
            !stderr.contains("TOPSECRET") && !stderr.contains("my-secret-pw"),
            "startup stderr leaked secret for --s3-peer-buckets={bad_peer:?}: {stderr}"
        );
        assert!(
            !stderr.contains('\r'),
            "startup stderr echoed raw carriage return for {bad_peer:?}: {stderr:?}"
        );
    }
}

#[tokio::test]
async fn test_server_explicit_s3_credentials_do_not_inherit_ambient_aws_session_token() {
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
    use tokio::net::TcpListener;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let saw_session_token = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let saw_region_ap = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let saw_session_c = saw_session_token.clone();
    let saw_region_c = saw_region_ap.clone();
    let mock_task = tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let saw_tok = saw_session_c.clone();
            let saw_reg = saw_region_c.clone();
            tokio::spawn(async move {
                let mut reader = BufReader::new(stream);
                loop {
                    let mut req_line = String::new();
                    if reader.read_line(&mut req_line).await.unwrap_or(0) == 0 {
                        break;
                    }
                    loop {
                        let mut line = String::new();
                        if reader.read_line(&mut line).await.unwrap_or(0) == 0 {
                            break;
                        }
                        let trimmed = line.trim();
                        if trimmed.is_empty() {
                            break;
                        }
                        let lower = trimmed.to_ascii_lowercase();
                        if lower.starts_with("x-amz-security-token:") {
                            saw_tok.store(true, std::sync::atomic::Ordering::Relaxed);
                        }
                        if lower.starts_with("authorization:")
                            && trimmed.contains("/ap-northeast-1/s3/")
                        {
                            saw_reg.store(true, std::sync::atomic::Ordering::Relaxed);
                        }
                    }
                    let resp = "HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n";
                    if reader.get_mut().write_all(resp.as_bytes()).await.is_err() {
                        break;
                    }
                }
            });
        }
    });

    let endpoint = format!("http://{addr}");
    let _server = testutils::spawn_server_with_env(
        &[
            ("S3_BUCKET", "explicit-cred-bucket"),
            ("S3_ENDPOINT", &endpoint),
            ("S3_ACCESS_KEY_ID", "explicit-ak"),
            ("S3_SECRET_ACCESS_KEY", "explicit-sk"),
            ("AWS_SESSION_TOKEN", "stale-ambient-session-token"),
            ("AWS_REGION", "ap-northeast-1"),
        ],
        &["--blob-store=s3"],
    )
    .await;

    assert!(
        !saw_session_token.load(std::sync::atomic::Ordering::Relaxed),
        "explicit S3_ACCESS_KEY_ID/S3_SECRET_ACCESS_KEY must not inherit ambient AWS_SESSION_TOKEN"
    );
    assert!(
        saw_region_ap.load(std::sync::atomic::Ordering::Relaxed),
        "S3 region should fall back to AWS_REGION=ap-northeast-1 when S3_REGION is unset"
    );
    mock_task.abort();
}

#[tokio::test]
async fn test_server_s3_startup_verifies_bucket_access_when_auto_create_disabled() {
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
    use tokio::net::TcpListener;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let return_403 = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(true));
    let return_403_c = return_403.clone();
    let mock_task = tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let deny = return_403_c.clone();
            tokio::spawn(async move {
                let mut reader = BufReader::new(stream);
                loop {
                    let mut req_line = String::new();
                    if reader.read_line(&mut req_line).await.unwrap_or(0) == 0 {
                        break;
                    }
                    loop {
                        let mut line = String::new();
                        if reader.read_line(&mut line).await.unwrap_or(0) == 0 {
                            break;
                        }
                        if line.trim().is_empty() {
                            break;
                        }
                    }
                    let resp = if deny.load(std::sync::atomic::Ordering::Relaxed) {
                        "HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\n\r\n"
                    } else {
                        "HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n"
                    };
                    if reader.get_mut().write_all(resp.as_bytes()).await.is_err() {
                        break;
                    }
                }
            });
        }
    });

    let endpoint = format!("http://{addr}");
    let endpoint_for_blocking = endpoint.clone();
    let denied = tokio::task::spawn_blocking(move || {
        run_server_cli(
            &[
                ("S3_BUCKET", "startup-verify-bucket"),
                ("S3_ENDPOINT", &endpoint_for_blocking),
            ],
            &[
                "--port=0",
                "--blob-store=s3",
                "--s3-auto-create-bucket=false",
            ],
        )
    })
    .await
    .expect("spawn_blocking should succeed");
    assert!(
        !denied.status.success(),
        "S3 startup with --s3-auto-create-bucket=false must fail fast on 403 HEAD bucket"
    );
    let denied_stderr = String::from_utf8_lossy(&denied.stderr);
    assert!(
        denied_stderr.contains("s3:ListBucket") && denied_stderr.contains("403"),
        "expected s3:ListBucket startup error on 403, got: {denied_stderr}"
    );

    return_403.store(false, std::sync::atomic::Ordering::Relaxed);
    let _ok_server = testutils::spawn_server_with_env(
        &[
            ("S3_BUCKET", "startup-verify-bucket"),
            ("S3_ENDPOINT", &endpoint),
        ],
        &["--blob-store=s3", "--s3-auto-create-bucket=false"],
    )
    .await;
    mock_task.abort();
}

#[tokio::test]
async fn test_server_s3_peer_bucket_verify_failure_warns_without_blocking_primary_startup() {
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
    use tokio::net::TcpListener;

    // Primary mock returns 200 OK; peer mock returns 403 Forbidden.
    let primary_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let primary_addr = primary_listener.local_addr().unwrap();
    let primary_task = tokio::spawn(async move {
        while let Ok((stream, _)) = primary_listener.accept().await {
            tokio::spawn(async move {
                let mut reader = BufReader::new(stream);
                loop {
                    let mut req_line = String::new();
                    if reader.read_line(&mut req_line).await.unwrap_or(0) == 0 {
                        break;
                    }
                    loop {
                        let mut line = String::new();
                        if reader.read_line(&mut line).await.unwrap_or(0) == 0 {
                            break;
                        }
                        if line.trim().is_empty() {
                            break;
                        }
                    }
                    let resp = "HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n";
                    if reader.get_mut().write_all(resp.as_bytes()).await.is_err() {
                        break;
                    }
                }
            });
        }
    });

    let peer_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let peer_addr = peer_listener.local_addr().unwrap();
    let peer_probed = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let peer_probed_c = peer_probed.clone();
    let peer_task = tokio::spawn(async move {
        while let Ok((stream, _)) = peer_listener.accept().await {
            let probed = peer_probed_c.clone();
            tokio::spawn(async move {
                let mut reader = BufReader::new(stream);
                loop {
                    let mut req_line = String::new();
                    if reader.read_line(&mut req_line).await.unwrap_or(0) == 0 {
                        break;
                    }
                    probed.store(true, std::sync::atomic::Ordering::Relaxed);
                    loop {
                        let mut line = String::new();
                        if reader.read_line(&mut line).await.unwrap_or(0) == 0 {
                            break;
                        }
                        if line.trim().is_empty() {
                            break;
                        }
                    }
                    let resp = "HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\n\r\n";
                    if reader.get_mut().write_all(resp.as_bytes()).await.is_err() {
                        break;
                    }
                }
            });
        }
    });

    // Also reserve and immediately drop a second local port so a second peer is unreachable.
    let closed_listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let closed_addr = closed_listener.local_addr().unwrap();
    drop(closed_listener);

    // A third peer accepts the TCP connection and holds it open without ever replying,
    // proving background peer probing does not stall primary startup.
    let stall_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let stall_addr = stall_listener.local_addr().unwrap();
    let stall_accepted = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let stall_accepted_c = stall_accepted.clone();
    let stall_task = tokio::spawn(async move {
        let mut held_streams = Vec::new();
        while let Ok((stream, _)) = stall_listener.accept().await {
            stall_accepted_c.store(true, std::sync::atomic::Ordering::Relaxed);
            held_streams.push(stream);
        }
    });

    let primary_endpoint = format!("http://{primary_addr}");
    let peer_specs = format!(
        "peer-denied=http://{peer_addr},peer-down=http://{closed_addr},peer-stalled=http://{stall_addr}"
    );
    let startup_start = std::time::Instant::now();
    let server = testutils::spawn_server_with_env(
        &[
            ("S3_BUCKET", "primary-healthy-bucket"),
            ("S3_ENDPOINT", &primary_endpoint),
            ("S3_PEER_BUCKETS", &peer_specs),
        ],
        &["--blob-store=s3", "--s3-auto-create-bucket=false"],
    )
    .await;

    let channel = tonic::transport::Endpoint::from_shared(server.url().to_string())
        .expect("valid server URL")
        .connect()
        .await
        .expect("primary server must still start when peer S3 buckets fail or stall");
    let mut health = HealthClient::new(channel);
    let res = health
        .check(HealthCheckRequest {
            service: String::new(),
        })
        .await
        .expect("health check should succeed despite failing or stalled S3 peers");
    assert_eq!(
        res.into_inner().status(),
        tonic_health::pb::health_check_response::ServingStatus::Serving
    );
    let elapsed = startup_start.elapsed();
    assert!(
        elapsed < std::time::Duration::from_secs(3),
        "primary startup + health check must not block on stalled S3 peers (took {elapsed:?})"
    );

    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(2);
    while tokio::time::Instant::now() < deadline {
        if peer_probed.load(std::sync::atomic::Ordering::Relaxed)
            && stall_accepted.load(std::sync::atomic::Ordering::Relaxed)
        {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(
        peer_probed.load(std::sync::atomic::Ordering::Relaxed),
        "403 peer S3 bucket should still be probed in the background during startup"
    );
    assert!(
        stall_accepted.load(std::sync::atomic::Ordering::Relaxed),
        "stalled peer S3 bucket should still be probed in the background during startup"
    );

    primary_task.abort();
    peer_task.abort();
    stall_task.abort();
}

#[test]
fn test_server_cloud_run_rejects_sqlite_and_local_blobs_fail_closed() {
    let cases: &[(&str, &[&str])] = &[
        (
            "sqlite default",
            &[
                "--port=0",
                "--store-type=sqlite",
                "--sqlite-path=/tmp/unused-cr.db",
            ],
        ),
        (
            "spanner with local blob-path",
            &[
                "--port=0",
                "--store-type=spanner",
                "--spanner-database=projects/p/instances/i/databases/d",
                "--blob-path=/tmp/unused-cr-blobs",
            ],
        ),
        (
            "postgres with local blob store",
            &[
                "--port=0",
                "--store-type=postgres",
                "--postgres-url=postgres://127.0.0.1:1/jj_server",
                "--blob-store=local",
            ],
        ),
        ("memory default (STORE_TYPE unset)", &["--port=0"]),
        (
            "memory with local blob-path",
            &[
                "--port=0",
                "--store-type=memory",
                "--blob-path=/tmp/unused-cr-blobs",
            ],
        ),
        (
            "spanner with in-memory blobs",
            &[
                "--port=0",
                "--store-type=spanner",
                "--spanner-database=projects/p/instances/i/databases/d",
                "--blob-store=memory",
            ],
        ),
        (
            "postgres with in-memory blobs",
            &[
                "--port=0",
                "--store-type=postgres",
                "--postgres-url=postgres://127.0.0.1:1/jj_server",
                "--blob-store=memory",
            ],
        ),
        (
            "spanner + gcs with LOCAL_PEER_BLOB_DIRS",
            &[
                "--port=0",
                "--store-type=spanner",
                "--spanner-database=projects/p/instances/i/databases/d",
                "--gcs-bucket=gs://valid-bucket",
                "--local-peer-blob-dirs=file:///peer=/tmp/unused-peer",
            ],
        ),
    ];

    for (label, args) in cases {
        let out = run_server_cli(&[("K_SERVICE", "jj-server")], args);
        assert!(
            !out.status.success(),
            "Cloud Run case '{label}' must fail closed at startup"
        );
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(
            stderr.contains("K_SERVICE")
                && stderr.contains("STORE_TYPE=spanner")
                && stderr.contains("STORE_TYPE=postgres")
                && stderr.contains("GCS_BUCKET")
                && stderr.contains("S3_BUCKET"),
            "unexpected stderr for Cloud Run case '{label}': {stderr}"
        );
    }

    // Valid shared metadata + shared object storage (with no local peer dirs) passes the
    // `K_SERVICE` storage guard and only fails later when connecting to the unreachable DB.
    let shared_out = run_server_cli(
        &[("K_SERVICE", "jj-server")],
        &[
            "--port=0",
            "--store-type=postgres",
            "--postgres-url=postgres://127.0.0.1:1/jj_server?sslmode=disable",
            "--s3-bucket=valid-bucket",
            "--s3-endpoint=http://127.0.0.1:1",
        ],
    );
    assert!(!shared_out.status.success());
    let shared_stderr = String::from_utf8_lossy(&shared_out.stderr);
    assert!(
        !shared_stderr.contains("K_SERVICE")
            && !shared_stderr.contains("Cloud Run environment detected"),
        "shared Postgres + S3 should pass K_SERVICE storage guard, got: {shared_stderr}"
    );
}

#[test]
fn test_migrate_only_sqlite_skips_spill_blob_auth_and_is_idempotent() {
    let dir = tempfile::tempdir().expect("tempdir");
    let db_path = dir.path().join("migrate_only.db");
    let db_path_str = db_path.to_str().expect("valid UTF-8 db path");

    // Create a regular file as the parent of SPILL_DIR so `prepare_spill_dir` would deterministically
    // fail with ENOTDIR (even if running as root) if `--migrate-only` attempted to prepare it.
    let spill_blocker = dir.path().join("spill-not-a-dir");
    std::fs::write(&spill_blocker, b"not a directory").expect("write spill blocker file");
    let unwritable_spill_dir = spill_blocker.join("spills");
    let unwritable_spill_str = unwritable_spill_dir
        .to_str()
        .expect("valid UTF-8 spill path");

    // Kubernetes migration Jobs inherit non-loopback HOST, METRICS_LISTEN, and SPILL_DIR without
    // auth tokens, a spill PVC, or blob-store credentials; --migrate-only must skip all of those,
    // apply the SQLite schema, and exit 0.
    let shared_env = [
        ("METRICS_LISTEN", "0.0.0.0:50052"),
        ("SPILL_DIR", unwritable_spill_str),
        ("K_SERVICE", "jj-server"),
    ];
    let out1 = run_server_cli(
        &shared_env,
        &[
            "--migrate-only",
            "--host=0.0.0.0",
            "--store-type=sqlite",
            "--sqlite-path",
            db_path_str,
        ],
    );
    assert!(
        out1.status.success(),
        "first jj-server --migrate-only failed: stderr={}",
        String::from_utf8_lossy(&out1.stderr)
    );
    assert!(
        db_path.exists(),
        "expected SQLite DB to be initialized at {}",
        db_path.display()
    );
    assert!(
        !unwritable_spill_dir.exists(),
        "--migrate-only must not create SPILL_DIR"
    );
    let mut sibling_blobs = db_path.as_os_str().to_os_string();
    sibling_blobs.push(".blobs");
    assert!(
        !std::path::PathBuf::from(sibling_blobs).exists(),
        "--migrate-only must not initialize local blob storage"
    );

    // Verify core schema tables were actually created.
    let conn =
        rusqlite::Connection::open_with_flags(&db_path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
            .expect("open migrated SQLite DB read-only");
    for table in [
        "projects",
        "repositories",
        "commits",
        "operations",
        "workspaces",
    ] {
        let found: Option<String> = conn
            .query_row(
                "SELECT name FROM sqlite_master WHERE type = 'table' AND name = ?1",
                [table],
                |row| row.get(0),
            )
            .ok();
        assert_eq!(
            found.as_deref(),
            Some(table),
            "expected SQLite table '{table}' to exist after --migrate-only"
        );
    }
    drop(conn);

    // Running --migrate-only a second time on the already-migrated DB is idempotent.
    let out2 = run_server_cli(
        &shared_env,
        &[
            "--migrate-only",
            "--host=0.0.0.0",
            "--store-type=sqlite",
            "--sqlite-path",
            db_path_str,
        ],
    );
    assert!(
        out2.status.success(),
        "second jj-server --migrate-only failed: stderr={}",
        String::from_utf8_lossy(&out2.stderr)
    );

    // `MIGRATE_ONLY=true` env var works identically to `--migrate-only`.
    let env_db_path = dir.path().join("migrate_only_env.db");
    let env_db_path_str = env_db_path.to_str().expect("valid UTF-8 env db path");
    let env_out = run_server_cli(
        &[
            ("MIGRATE_ONLY", "true"),
            ("METRICS_LISTEN", "0.0.0.0:50052"),
            ("SPILL_DIR", unwritable_spill_str),
        ],
        &[
            "--host=0.0.0.0",
            "--store-type=sqlite",
            "--sqlite-path",
            env_db_path_str,
        ],
    );
    assert!(
        env_out.status.success(),
        "MIGRATE_ONLY=true failed: stderr={}",
        String::from_utf8_lossy(&env_out.stderr)
    );
    assert!(
        env_db_path.exists(),
        "expected SQLite DB to be initialized via MIGRATE_ONLY=true at {}",
        env_db_path.display()
    );
    let env_conn = rusqlite::Connection::open_with_flags(
        &env_db_path,
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .expect("open env-migrated SQLite DB read-only");
    let env_repos: Option<String> = env_conn
        .query_row(
            "SELECT name FROM sqlite_master WHERE type = 'table' AND name = 'repositories'",
            [],
            |row| row.get(0),
        )
        .ok();
    assert_eq!(env_repos.as_deref(), Some("repositories"));

    // `--help` documents `--migrate-only` and `MIGRATE_ONLY`.
    let help = run_server_cli(&[], &["--help"]);
    assert!(help.status.success());
    let help_stdout = String::from_utf8_lossy(&help.stdout);
    assert!(
        help_stdout.contains("--migrate-only") && help_stdout.contains("MIGRATE_ONLY"),
        "--help missing --migrate-only / MIGRATE_ONLY: {help_stdout}"
    );
}

#[test]
fn test_migrate_only_fails_closed_on_memory_and_invalid_backend_configs() {
    // Default `--store-type` (memory) and explicit `--store-type=memory` must fail closed
    // so a misconfigured migration Job with unset STORE_TYPE never silently exits 0.
    for (env_vars, args, label) in [
        (&[][..], &["--migrate-only"][..], "default memory via CLI"),
        (
            &[][..],
            &["--migrate-only", "--store-type=memory"][..],
            "explicit memory via CLI",
        ),
        (
            &[("MIGRATE_ONLY", "true")][..],
            &[][..],
            "default memory via MIGRATE_ONLY=true",
        ),
    ] {
        let out = run_server_cli(env_vars, args);
        assert!(
            !out.status.success(),
            "--migrate-only on memory ({label}) must fail closed"
        );
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(
            stderr.contains("--migrate-only") && stderr.contains("memory"),
            "unexpected stderr for {label}: {stderr}"
        );
    }

    // In-memory SQLite (`:memory:`) also fails closed under `--migrate-only`.
    let sqlite_mem = run_server_cli(
        &[],
        &[
            "--migrate-only",
            "--store-type=sqlite",
            "--sqlite-path=:memory:",
        ],
    );
    assert!(
        !sqlite_mem.status.success(),
        "--migrate-only with --sqlite-path=:memory: must fail closed"
    );
    let sqlite_mem_stderr = String::from_utf8_lossy(&sqlite_mem.stderr);
    assert!(
        sqlite_mem_stderr.contains(":memory:"),
        "unexpected stderr for sqlite :memory:: {sqlite_mem_stderr}"
    );

    // Postgres: missing URL fails fast cleanly.
    let pg_no_url = run_server_cli(&[], &["--migrate-only", "--store-type=postgres"]);
    assert!(!pg_no_url.status.success());
    let pg_no_url_stderr = String::from_utf8_lossy(&pg_no_url.stderr);
    assert!(
        pg_no_url_stderr.contains("--postgres-url"),
        "unexpected stderr for postgres missing URL: {pg_no_url_stderr}"
    );

    // Postgres: `--postgres-max-conns=0` fails fast cleanly instead of clamping.
    let pg_zero_conns = run_server_cli(
        &[],
        &[
            "--migrate-only",
            "--store-type=postgres",
            "--postgres-url=postgres://127.0.0.1:1/jj_server",
            "--postgres-max-conns=0",
        ],
    );
    assert!(!pg_zero_conns.status.success());
    let pg_zero_conns_stderr = String::from_utf8_lossy(&pg_zero_conns.stderr);
    assert!(
        pg_zero_conns_stderr.contains("--postgres-max-conns"),
        "unexpected stderr for postgres max_conns=0: {pg_zero_conns_stderr}"
    );

    // Postgres: blank `POSTGRES_CA_CERT` and contradictory `sslmode=disable` + `--postgres-ca-cert`
    // fail closed without leaking passwords.
    let pg_blank_ca = run_server_cli(
        &[
            ("POSTGRES_URL", "postgres://127.0.0.1:1/jj_server"),
            ("POSTGRES_CA_CERT", "   "),
        ],
        &["--migrate-only", "--store-type=postgres"],
    );
    assert!(!pg_blank_ca.status.success());
    let pg_blank_ca_stderr = String::from_utf8_lossy(&pg_blank_ca.stderr);
    assert!(
        pg_blank_ca_stderr.contains("--postgres-ca-cert"),
        "unexpected stderr for blank POSTGRES_CA_CERT: {pg_blank_ca_stderr}"
    );

    let pg_bad_tls = run_server_cli(
        &[(
            "POSTGRES_URL",
            "postgres://u:pg-migrate-secret@127.0.0.1:1/db?sslmode=disable",
        )],
        &[
            "--migrate-only",
            "--store-type=postgres",
            "--postgres-ca-cert=/nonexistent/ca.pem",
        ],
    );
    assert!(!pg_bad_tls.status.success());
    let pg_bad_tls_stderr = String::from_utf8_lossy(&pg_bad_tls.stderr);
    assert!(
        pg_bad_tls_stderr.contains("--postgres-ca-cert") && pg_bad_tls_stderr.contains("disable"),
        "unexpected stderr for postgres bad TLS: {pg_bad_tls_stderr}"
    );
    assert!(
        !pg_bad_tls_stderr.contains("pg-migrate-secret"),
        "stderr leaked password: {pg_bad_tls_stderr}"
    );

    // Spanner: missing `--spanner-database`, malformed resource path (missing project segment),
    // and `--spanner-emulator` without an endpoint all fail fast cleanly.
    let spanner_no_db = run_server_cli(&[], &["--migrate-only", "--store-type=spanner"]);
    assert!(!spanner_no_db.status.success());
    let spanner_no_db_stderr = String::from_utf8_lossy(&spanner_no_db.stderr);
    assert!(
        spanner_no_db_stderr.contains("--spanner-database"),
        "unexpected stderr for spanner missing database: {spanner_no_db_stderr}"
    );

    let spanner_missing_project = run_server_cli(
        &[],
        &[
            "--migrate-only",
            "--store-type=spanner",
            "--spanner-database=projects//instances/i/databases/d",
        ],
    );
    assert!(!spanner_missing_project.status.success());
    let spanner_missing_project_stderr = String::from_utf8_lossy(&spanner_missing_project.stderr);
    assert!(
        spanner_missing_project_stderr.contains("invalid Spanner database path"),
        "unexpected stderr for spanner missing project: {spanner_missing_project_stderr}"
    );

    let spanner_emu_no_ep = run_server_cli(
        &[],
        &[
            "--migrate-only",
            "--store-type=spanner",
            "--spanner-database=projects/p/instances/i/databases/d",
            "--spanner-emulator",
        ],
    );
    assert!(!spanner_emu_no_ep.status.success());
    let spanner_emu_no_ep_stderr = String::from_utf8_lossy(&spanner_emu_no_ep.stderr);
    assert!(
        spanner_emu_no_ep_stderr.contains("--spanner-endpoint")
            && spanner_emu_no_ep_stderr.contains("SPANNER_EMULATOR_HOST"),
        "unexpected stderr for spanner emulator without endpoint: {spanner_emu_no_ep_stderr}"
    );
}

#[tokio::test]
async fn test_server_k8s_allowed_service_accounts_startup_validation() {
    // Blank, whitespace-only, and trailing/empty comma entries must fail closed at startup both
    // via env var and CLI flag, even when TokenReview URL and audience are configured.
    for bad in [
        "",
        "   ",
        ",",
        " , ",
        "local/console,",
        ",local/console",
        "local/console,,local/seed",
    ] {
        let env_out = run_server_cli(
            &[
                (
                    "JJ_SERVER_AUTH_K8S_TOKENREVIEW_URL",
                    "https://kubernetes.default.svc",
                ),
                ("JJ_SERVER_AUTH_K8S_TOKENREVIEW_AUD", "jj-server"),
                ("JJ_SERVER_AUTH_K8S_ALLOWED_SERVICE_ACCOUNTS", bad),
            ],
            &["--port=0"],
        );
        assert!(
            !env_out.status.success(),
            "JJ_SERVER_AUTH_K8S_ALLOWED_SERVICE_ACCOUNTS={bad:?} must fail closed"
        );
        let env_stderr = String::from_utf8_lossy(&env_out.stderr);
        assert!(
            env_stderr.contains("--auth-k8s-allowed-service-accounts"),
            "unexpected stderr for env {bad:?}: {env_stderr}"
        );

        let cli_arg = format!("--auth-k8s-allowed-service-accounts={bad}");
        let cli_out = run_server_cli(
            &[],
            &[
                "--port=0",
                "--auth-k8s-tokenreview-url=https://kubernetes.default.svc",
                "--auth-k8s-tokenreview-aud=jj-server",
                &cli_arg,
            ],
        );
        assert!(!cli_out.status.success(), "{cli_arg:?} must fail closed");
        let cli_stderr = String::from_utf8_lossy(&cli_out.stderr);
        assert!(
            cli_stderr.contains("--auth-k8s-allowed-service-accounts"),
            "unexpected stderr for CLI {bad:?}: {cli_stderr}"
        );
    }

    // Malformed ServiceAccount entries fail closed during validator construction.
    for malformed in [
        "invalid-no-slash",
        "system:serviceaccount:local:sa/extra",
        "system:serviceaccount:local:",
    ] {
        let cli_arg = format!("--auth-k8s-allowed-service-accounts={malformed}");
        let out = run_server_cli(
            &[],
            &[
                "--port=0",
                "--auth-k8s-tokenreview-url=https://kubernetes.default.svc",
                "--auth-k8s-tokenreview-aud=jj-server",
                &cli_arg,
            ],
        );
        assert!(
            !out.status.success(),
            "malformed allowlist entry {malformed:?} must fail closed"
        );
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(
            stderr.contains("invalid allowed Kubernetes ServiceAccount"),
            "unexpected stderr for malformed {malformed:?}: {stderr}"
        );
    }

    // Setting --auth-k8s-allowed-service-accounts (CLI or env) without --auth-k8s-tokenreview-url
    // fails closed cleanly.
    let no_url_cli = run_server_cli(
        &[],
        &[
            "--port=0",
            "--auth-k8s-allowed-service-accounts=local/console",
        ],
    );
    assert!(
        !no_url_cli.status.success(),
        "--auth-k8s-allowed-service-accounts without --auth-k8s-tokenreview-url must fail closed"
    );
    assert!(
        String::from_utf8_lossy(&no_url_cli.stderr).contains("--auth-k8s-tokenreview-url"),
        "unexpected stderr: {}",
        String::from_utf8_lossy(&no_url_cli.stderr)
    );

    let no_url_env = run_server_cli(
        &[(
            "JJ_SERVER_AUTH_K8S_ALLOWED_SERVICE_ACCOUNTS",
            "local/console",
        )],
        &["--port=0"],
    );
    assert!(
        !no_url_env.status.success(),
        "JJ_SERVER_AUTH_K8S_ALLOWED_SERVICE_ACCOUNTS without URL must fail closed"
    );
    assert!(
        String::from_utf8_lossy(&no_url_env.stderr).contains("--auth-k8s-tokenreview-url"),
        "unexpected stderr: {}",
        String::from_utf8_lossy(&no_url_env.stderr)
    );

    // Valid comma-separated allowlist with TokenReview URL + audience starts cleanly.
    let server = testutils::spawn_server_with_args(&[
        "--auth-k8s-tokenreview-url=https://kubernetes.default.svc",
        "--auth-k8s-tokenreview-aud=jj-server",
        "--auth-k8s-allowed-service-accounts=local/console,system:serviceaccount:local:seed",
    ])
    .await;
    let channel = tonic::transport::Endpoint::from_shared(server.url().to_string())
        .expect("valid endpoint")
        .connect()
        .await
        .expect("connect to k8s allowlist server succeeded");
    let mut health = HealthClient::new(channel.clone());
    let res = health
        .check(HealthCheckRequest {
            service: String::new(),
        })
        .await
        .expect("health check should succeed");
    assert_eq!(
        res.into_inner().status(),
        tonic_health::pb::health_check_response::ServingStatus::Serving
    );
    let mut backend = BackendServiceClient::new(channel);
    let err = backend
        .register_repository(Request::new(RegisterRepositoryRequest {
            project_id: "k8s-allowlist-proj".to_string(),
            repo_id: None,
            name: None,
            hash_algorithm: 0,
        }))
        .await
        .expect_err("unauthenticated RPC must fail when k8s TokenReview allowlist is enabled");
    assert_eq!(err.code(), Code::Unauthenticated);

    // Repeated CLI flags are also accepted cleanly.
    let repeated_server = testutils::spawn_server_with_args(&[
        "--auth-k8s-tokenreview-url=https://kubernetes.default.svc",
        "--auth-k8s-tokenreview-aud=jj-server",
        "--auth-k8s-allowed-service-accounts=local/console",
        "--auth-k8s-allowed-service-accounts=system:serviceaccount:local:seed",
    ])
    .await;
    let repeated_channel =
        tonic::transport::Endpoint::from_shared(repeated_server.url().to_string())
            .expect("valid endpoint")
            .connect()
            .await
            .expect("connect to repeated-flag k8s allowlist server succeeded");
    let mut repeated_health = HealthClient::new(repeated_channel);
    assert_eq!(
        repeated_health
            .check(HealthCheckRequest {
                service: String::new(),
            })
            .await
            .expect("health check should succeed")
            .into_inner()
            .status(),
        tonic_health::pb::health_check_response::ServingStatus::Serving
    );
}

#[tokio::test]
async fn test_server_grpc_max_message_bytes_validation_and_enforcement() {
    for bad in ["0", "1048575", "536870913", "not-a-number"] {
        let cli_arg = format!("--grpc-max-message-bytes={bad}");
        let cli_out = run_server_cli(&[], &["--port=0", &cli_arg]);
        assert!(
            !cli_out.status.success(),
            "--grpc-max-message-bytes={bad} must fail at startup"
        );
        let cli_stderr = String::from_utf8_lossy(&cli_out.stderr);
        assert!(
            cli_stderr.contains("--grpc-max-message-bytes"),
            "unexpected stderr for CLI {bad:?}: {cli_stderr}"
        );

        let env_out = run_server_cli(&[("GRPC_MAX_MESSAGE_BYTES", bad)], &["--port=0"]);
        assert!(
            !env_out.status.success(),
            "GRPC_MAX_MESSAGE_BYTES={bad} must fail at startup"
        );
        let env_stderr = String::from_utf8_lossy(&env_out.stderr);
        assert!(
            env_stderr.contains("--grpc-max-message-bytes"),
            "unexpected stderr for env {bad:?}: {env_stderr}"
        );
    }

    // Spawn a real server with a 1 MiB gRPC message cap and verify unary WriteFile enforcement.
    let limit = 1024 * 1024;
    let server = testutils::spawn_server_with_args(&["--grpc-max-message-bytes=1048576"]).await;
    let channel = tonic::transport::Endpoint::from_shared(server.url().to_string())
        .expect("valid endpoint")
        .connect()
        .await
        .expect("connect to server with 1 MiB gRPC limit succeeded");

    let mut backend = BackendServiceClient::new(channel)
        .max_encoding_message_size(limit * 2)
        .max_decoding_message_size(limit * 2);

    backend
        .register_repository(Request::new(RegisterRepositoryRequest {
            project_id: "grpc-limit-proj".to_string(),
            repo_id: None,
            name: None,
            hash_algorithm: 0,
        }))
        .await
        .expect("RegisterRepository should succeed");

    let ok_resp = backend
        .write_file(Request::new(WriteFileRequest {
            project_id: "grpc-limit-proj".to_string(),
            content: vec![b'a'; 512 * 1024],
            path: String::new(),
        }))
        .await
        .expect("WriteFile within 1 MiB limit should succeed")
        .into_inner();
    assert_eq!(ok_resp.file_id.len(), 20);

    let err = backend
        .write_file(Request::new(WriteFileRequest {
            project_id: "grpc-limit-proj".to_string(),
            content: vec![b'b'; limit + 1],
            path: String::new(),
        }))
        .await
        .expect_err("WriteFile exceeding 1 MiB gRPC message limit must fail");
    assert_eq!(err.code(), Code::OutOfRange);
}

async fn raw_http1_bytes_request(addr: std::net::SocketAddr, request: &[u8]) -> String {
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

    let mut stream = tokio::net::TcpStream::connect(addr)
        .await
        .expect("connect to metrics/admin port");
    stream
        .write_all(request)
        .await
        .expect("write HTTP/1.1 request");
    let mut resp = String::new();
    stream
        .read_to_string(&mut resp)
        .await
        .expect("read HTTP/1.1 response");
    resp
}

async fn raw_http1_request(addr: std::net::SocketAddr, request: &str) -> String {
    raw_http1_bytes_request(addr, request.as_bytes()).await
}

fn grpc_length_prefixed_frame(msg: &impl prost::Message) -> Vec<u8> {
    let payload = msg.encode_to_vec();
    let mut frame = Vec::with_capacity(5 + payload.len());
    frame.push(0);
    frame.extend_from_slice(&(payload.len() as u32).to_be_bytes());
    frame.extend_from_slice(&payload);
    frame
}

#[tokio::test]
async fn test_metrics_listen_enforces_non_loopback_bind_auth_policy() {
    use jj_server_common::v1::admin_client::AdminClient;
    use jj_server_common::v1::{ObjectFormat, RegisterProjectRequest};
    use std::net::{IpAddr, Ipv4Addr, SocketAddr};

    // 1. Loopback --host paired with non-loopback --metrics-listen without auth or
    //    --allow-unauthenticated must fail closed before touching storage.
    let dir = tempfile::tempdir().expect("tempdir");
    let sqlite_path = dir.path().join("must_not_be_created.db");
    let sqlite_arg = format!("--sqlite-path={}", sqlite_path.display());

    for (env_vars, extra_args) in [
        (
            &[][..],
            &[
                "--host=127.0.0.1",
                "--port=0",
                "--store-type=sqlite",
                &sqlite_arg,
                "--metrics-listen=0.0.0.0:0",
            ][..],
        ),
        (
            &[("METRICS_LISTEN", "0.0.0.0:0")][..],
            &[
                "--host=127.0.0.1",
                "--port=0",
                "--store-type=sqlite",
                &sqlite_arg,
            ][..],
        ),
        (
            &[("JJ_SERVER_ALLOW_UNAUTHENTICATED", "false")][..],
            &[
                "--host=127.0.0.1",
                "--port=0",
                "--store-type=sqlite",
                &sqlite_arg,
                "--metrics-listen=0.0.0.0:0",
            ][..],
        ),
        (
            &[][..],
            &[
                "--host=127.0.0.1",
                "--port=0",
                "--store-type=sqlite",
                &sqlite_arg,
                "--metrics-listen=[::]:0",
            ][..],
        ),
    ] {
        let out = run_server_cli(env_vars, extra_args);
        assert!(
            !out.status.success(),
            "non-loopback --metrics-listen without auth must fail closed (env={env_vars:?}, args={extra_args:?})"
        );
        let stderr = String::from_utf8_lossy(&out.stderr);
        for expected in [
            "--metrics-listen",
            "jj_server.v1.Admin",
            "refusing to bind non-loopback",
            "--allow-unauthenticated",
            "JJ_SERVER_ALLOW_UNAUTHENTICATED=true",
        ] {
            assert!(
                stderr.contains(expected),
                "missing {expected:?} in stderr (env={env_vars:?}, args={extra_args:?}): {stderr}"
            );
        }
        assert!(
            !sqlite_path.exists(),
            "SQLite DB should not be created when --metrics-listen bind-auth policy fails"
        );
    }

    // 2. Non-loopback --metrics-listen with --allow-unauthenticated succeeds and serves Admin gRPC.
    let unauth_server = testutils::spawn_server_with_args(&[
        "--host=127.0.0.1",
        "--metrics-listen=0.0.0.0:0",
        "--allow-unauthenticated",
    ])
    .await;
    let unauth_bound = unauth_server
        .metrics_addr()
        .expect("metrics listener address should be logged");
    assert_eq!(unauth_bound.ip(), IpAddr::V4(Ipv4Addr::UNSPECIFIED));
    let unauth_channel = tonic::transport::Endpoint::from_shared(format!(
        "http://127.0.0.1:{}",
        unauth_bound.port()
    ))
    .expect("valid loopback admin endpoint")
    .connect()
    .await
    .expect("connect to 0.0.0.0 metrics/admin port via 127.0.0.1");
    let mut unauth_admin = AdminClient::new(unauth_channel);
    let unauth_ok = unauth_admin
        .register_project(Request::new(RegisterProjectRequest {
            project_id: "unauth-metrics-proj".to_string(),
            object_format: ObjectFormat::Sha1 as i32,
        }))
        .await
        .expect("Admin/RegisterProject should succeed with --allow-unauthenticated")
        .into_inner();
    assert_eq!(unauth_ok.project_id, "unauth-metrics-proj");
    drop(unauth_server);

    // 3. Non-loopback --metrics-listen with --auth-token succeeds (both with loopback --host and
    //    with non-loopback --host=0.0.0.0 as used by Kubernetes overlays) and enforces auth.
    for host_arg in ["--host=127.0.0.1", "--host=0.0.0.0"] {
        let authed_server = testutils::spawn_server_with_args(&[
            host_arg,
            "--metrics-listen=0.0.0.0:0",
            "--auth-token=metrics-bind-secret",
        ])
        .await;
        let bound = authed_server
            .metrics_addr()
            .expect("metrics listener address should be logged");
        assert_eq!(bound.ip(), IpAddr::V4(Ipv4Addr::UNSPECIFIED));
        let loopback_peer = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), bound.port());

        // Non-loopback bind keeps /perfz and /metrics open while leaving POST /perfz/reset
        // unmounted (HTTP 404) even with admin_router merged.
        let perfz_resp = raw_http1_request(
            loopback_peer,
            "GET /perfz HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
        )
        .await;
        assert!(
            perfz_resp.starts_with("HTTP/1.1 200 OK"),
            "expected 200 OK from /perfz on 0.0.0.0, got: {perfz_resp}"
        );
        let metrics_resp = raw_http1_request(
            loopback_peer,
            "GET /metrics HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
        )
        .await;
        assert!(
            metrics_resp.starts_with("HTTP/1.1 200 OK") && metrics_resp.contains("jj_server_"),
            "expected Prometheus 200 OK from /metrics on 0.0.0.0, got: {metrics_resp}"
        );
        let reset_resp = raw_http1_request(
            loopback_peer,
            "POST /perfz/reset HTTP/1.1\r\nHost: localhost\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
        )
        .await;
        assert!(
            reset_resp.starts_with("HTTP/1.1 404 Not Found"),
            "expected 404 from POST /perfz/reset on non-loopback 0.0.0.0, got: {reset_resp}"
        );

        let channel =
            tonic::transport::Endpoint::from_shared(format!("http://127.0.0.1:{}", bound.port()))
                .expect("valid loopback admin endpoint")
                .connect()
                .await
                .expect("connect to authenticated 0.0.0.0 metrics/admin port via 127.0.0.1");
        let mut admin = AdminClient::new(channel);

        let err = admin
            .register_project(Request::new(RegisterProjectRequest {
                project_id: "authed-metrics-proj".to_string(),
                object_format: ObjectFormat::Sha1 as i32,
            }))
            .await
            .expect_err("unauthenticated Admin/RegisterProject must fail when --auth-token is set");
        assert_eq!(err.code(), Code::Unauthenticated);

        let mut req = Request::new(RegisterProjectRequest {
            project_id: "authed-metrics-proj".to_string(),
            object_format: ObjectFormat::Sha1 as i32,
        });
        req.metadata_mut().insert(
            "authorization",
            "Bearer metrics-bind-secret".parse().unwrap(),
        );
        let ok = admin
            .register_project(req)
            .await
            .expect("authenticated Admin/RegisterProject should succeed")
            .into_inner();
        assert_eq!(ok.project_id, "authed-metrics-proj");
    }

    // 4. Loopback --host and loopback --metrics-listen without auth succeeds (local demo flow),
    //    while HTTP/1.1 CSRF-style POSTs to jj_server.v1.Admin are still rejected before AdminServer.
    let loopback_server =
        testutils::spawn_server_with_args(&["--host=127.0.0.1", "--metrics-listen=127.0.0.1:0"])
            .await;
    let loopback_bound = loopback_server
        .metrics_addr()
        .expect("loopback metrics listener address should be logged");
    assert!(loopback_bound.ip().is_loopback());

    let csrf_frame = grpc_length_prefixed_frame(&RegisterProjectRequest {
        project_id: "loopback-metrics-proj".to_string(),
        object_format: ObjectFormat::Sha1 as i32,
    });
    let mut csrf_req = format!(
        "POST /jj_server.v1.Admin/RegisterProject HTTP/1.1\r\nHost: localhost\r\nContent-Type: text/plain\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        csrf_frame.len()
    )
    .into_bytes();
    csrf_req.extend_from_slice(&csrf_frame);
    let csrf_resp = raw_http1_bytes_request(loopback_bound, &csrf_req).await;
    assert!(
        csrf_resp.starts_with("HTTP/1.1 426 Upgrade Required"),
        "expected 426 Upgrade Required for unauthenticated HTTP/1.1 text/plain Admin POST, got: {csrf_resp}"
    );
    assert!(
        !csrf_resp.to_ascii_lowercase().contains("\r\ngrpc-status:"),
        "HTTP/1.1 request must be rejected before gRPC/AdminServer dispatch, got: {csrf_resp}"
    );

    let loopback_channel =
        tonic::transport::Endpoint::from_shared(format!("http://{loopback_bound}"))
            .expect("valid loopback admin endpoint")
            .connect()
            .await
            .expect("connect to loopback metrics/admin port");
    let mut loopback_admin = AdminClient::new(loopback_channel);
    let loopback_ok = loopback_admin
        .register_project(Request::new(RegisterProjectRequest {
            project_id: "loopback-metrics-proj".to_string(),
            object_format: ObjectFormat::Sha1 as i32,
        }))
        .await
        .expect("loopback unauthenticated Admin/RegisterProject should succeed")
        .into_inner();
    assert_eq!(loopback_ok.project_id, "loopback-metrics-proj");
    assert!(
        loopback_ok.created,
        "HTTP/1.1 CSRF-style Admin POST must not have registered the project"
    );
}

#[tokio::test]
async fn test_metrics_listen_serves_healthz_statz_and_authenticated_admin_grpc() {
    use jj_server_common::v1::admin_client::AdminClient;
    use jj_server_common::v1::{ObjectFormat, RegisterProjectRequest};

    let server = testutils::spawn_server_with_env(
        &[("JJ_SERVER_AUTH_TOKEN", "admin-port-secret")],
        &["--metrics-listen=127.0.0.1:0"],
    )
    .await;
    let admin_addr = server
        .metrics_addr()
        .expect("metrics listener address should be logged");

    // 1. HTTP /healthz, /statz, and loopback POST /perfz/reset stay open without authentication,
    //    while unknown paths still return HTTP 404.
    let resp = raw_http1_request(
        admin_addr,
        "GET /healthz HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
    )
    .await;
    assert!(
        resp.starts_with("HTTP/1.1 200 OK"),
        "expected 200 OK from /healthz, got: {resp}"
    );
    assert!(resp.ends_with("\r\n\r\nok\n"), "unexpected body: {resp}");

    let statz_resp = raw_http1_request(
        admin_addr,
        "GET /statz HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
    )
    .await;
    assert!(
        statz_resp.starts_with("HTTP/1.1 200 OK"),
        "expected 200 OK from /statz, got: {statz_resp}"
    );
    assert!(
        statz_resp.contains("\"total_commits\""),
        "unexpected /statz body: {statz_resp}"
    );

    let loopback_reset = raw_http1_request(
        admin_addr,
        "POST /perfz/reset HTTP/1.1\r\nHost: localhost\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
    )
    .await;
    assert!(
        loopback_reset.starts_with("HTTP/1.1 200 OK"),
        "expected 200 OK from loopback POST /perfz/reset, got: {loopback_reset}"
    );

    let unknown_resp = raw_http1_request(
        admin_addr,
        "GET /no-such-route HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
    )
    .await;
    assert!(
        unknown_resp.starts_with("HTTP/1.1 404 Not Found"),
        "expected 404 Not Found for unknown route, got: {unknown_resp}"
    );

    // 2. HTTP/1.1 requests to jj_server.v1.Admin (including POST with Content-Type: text/plain and
    //    a valid raw gRPC frame, or Content-Type: application/grpc) are rejected with 426 before
    //    reaching ServerAuthLayer or AdminServer; HTTP/2 non-POST and non-gRPC Content-Type are
    //    rejected with 405 and 415 respectively.
    let raw_register_frame = grpc_length_prefixed_frame(&RegisterProjectRequest {
        project_id: "admin-port-proj".to_string(),
        object_format: ObjectFormat::Sha1 as i32,
    });
    let mut http1_text_plain_post = format!(
        "POST /jj_server.v1.Admin/RegisterProject HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer admin-port-secret\r\nContent-Type: text/plain\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        raw_register_frame.len()
    )
    .into_bytes();
    http1_text_plain_post.extend_from_slice(&raw_register_frame);
    let mut http1_grpc_post = format!(
        "POST /jj_server.v1.Admin/RegisterProject HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer admin-port-secret\r\nContent-Type: application/grpc\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        raw_register_frame.len()
    )
    .into_bytes();
    http1_grpc_post.extend_from_slice(&raw_register_frame);
    for (label, raw_req) in [
        (
            "HTTP/1.1 POST application/grpc (unauth)",
            b"POST /jj_server.v1.Admin/RegisterProject HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/grpc\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                .to_vec(),
        ),
        (
            "HTTP/1.1 POST text/plain with raw gRPC frame",
            http1_text_plain_post,
        ),
        (
            "HTTP/1.1 POST application/grpc with raw gRPC frame",
            http1_grpc_post,
        ),
        (
            "HTTP/1.1 GET",
            b"GET /jj_server.v1.Admin/GetStats HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"
                .to_vec(),
        ),
    ] {
        let resp = raw_http1_bytes_request(admin_addr, &raw_req).await;
        let lower = resp.to_ascii_lowercase();
        assert!(
            resp.starts_with("HTTP/1.1 426 Upgrade Required"),
            "expected 426 Upgrade Required for {label}, got: {resp}"
        );
        assert!(
            lower.contains("\r\nupgrade: h2c\r\n"),
            "expected Upgrade: h2c header for {label}, got: {resp}"
        );
        assert!(
            !lower.contains("\r\ngrpc-status:"),
            "{label} must be rejected before auth/AdminServer, got: {resp}"
        );
    }

    let h2_client = reqwest::Client::builder()
        .http2_prior_knowledge()
        .build()
        .expect("build HTTP/2 client");
    let h2_get = h2_client
        .get(format!("http://{admin_addr}/jj_server.v1.Admin/GetStats"))
        .header("content-type", "application/grpc")
        .send()
        .await
        .expect("send HTTP/2 GET to Admin");
    assert_eq!(h2_get.status(), reqwest::StatusCode::METHOD_NOT_ALLOWED);
    assert_eq!(h2_get.headers().get("allow").unwrap(), "POST");

    let h2_text_plain = h2_client
        .post(format!(
            "http://{admin_addr}/jj_server.v1.Admin/RegisterProject"
        ))
        .header("authorization", "Bearer admin-port-secret")
        .header("content-type", "text/plain")
        .body(raw_register_frame)
        .send()
        .await
        .expect("send HTTP/2 text/plain POST to Admin");
    assert_eq!(
        h2_text_plain.status(),
        reqwest::StatusCode::UNSUPPORTED_MEDIA_TYPE
    );

    // 3. gRPC jj_server.v1.Admin on --metrics-listen enforces auth and accepts >16 KiB HTTP/2
    //    header lists (64 KiB cap matching the main gRPC port).
    let channel = tonic::transport::Endpoint::from_shared(format!("http://{admin_addr}"))
        .expect("valid admin endpoint")
        .connect()
        .await
        .expect("connect gRPC to metrics/admin port");
    let mut admin = AdminClient::new(channel);

    let unauth_err = admin
        .register_project(Request::new(RegisterProjectRequest {
            project_id: "admin-port-proj".to_string(),
            object_format: ObjectFormat::Sha1 as i32,
        }))
        .await
        .expect_err("unauthenticated Admin/RegisterProject on metrics port must fail");
    assert_eq!(unauth_err.code(), Code::Unauthenticated);

    let mut authed_req = Request::new(RegisterProjectRequest {
        project_id: "admin-port-proj".to_string(),
        object_format: ObjectFormat::Sha1 as i32,
    });
    authed_req
        .metadata_mut()
        .insert("authorization", "Bearer admin-port-secret".parse().unwrap());
    let ok = admin
        .register_project(authed_req)
        .await
        .expect("authenticated Admin/RegisterProject on metrics port should succeed")
        .into_inner();
    assert_eq!(ok.project_id, "admin-port-proj");
    assert!(
        ok.created,
        "rejected HTTP/1.1 and text/plain requests must not have registered admin-port-proj"
    );

    // A 16 KiB Bearer token pushes total HTTP/2 header-list size past hyper's default 16 KiB
    // limit; with the 64 KiB cap it reaches ServerAuthLayer and returns UNAUTHENTICATED rather
    // than failing HTTP/2 header framing.
    let mut large_header_req = Request::new(RegisterProjectRequest {
        project_id: "admin-port-large-header".to_string(),
        object_format: ObjectFormat::Sha1 as i32,
    });
    let large_bearer = format!("Bearer {}", "x".repeat(16 * 1024));
    large_header_req
        .metadata_mut()
        .insert("authorization", large_bearer.parse().unwrap());
    let large_err = admin
        .register_project(large_header_req)
        .await
        .expect_err("large invalid Bearer token must be rejected by ServerAuthLayer");
    assert_eq!(
        large_err.code(),
        Code::Unauthenticated,
        "expected gRPC UNAUTHENTICATED from ServerAuthLayer (not HTTP/2 framing error), got: {large_err:?}"
    );
    assert!(
        large_err.message().contains("invalid bearer token"),
        "expected ServerAuthLayer rejection message, got: {large_err:?}"
    );
}

/// `docker stop` sends SIGTERM and kills the container after its grace period;
/// the server must shut down cleanly on SIGTERM well within that.
#[cfg(unix)]
#[tokio::test]
async fn test_server_exits_cleanly_on_sigterm() {
    let mut server = testutils::spawn_server().await;
    let status = server
        .sigterm_and_wait(std::time::Duration::from_secs(5))
        .await;
    assert!(
        status.success(),
        "server should exit with status 0, got {status}"
    );
}
