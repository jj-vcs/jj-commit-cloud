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

use std::ffi::OsStr;
use std::time::{Duration, Instant};

use super::containers::{
    ContainerPortProbe, FAKE_GCS_SERVER_IMAGE, MINIO_IMAGE, POSTGRES_IMAGE, SPANNER_EMULATOR_IMAGE,
    wait_for_container_ports_with_bin,
};
use super::health::{
    build_health_endpoint, check_grpc_health_with_token, is_https_url, resolve_bearer_token_with,
    wait_until_healthy_with_containers_poll,
};
use super::native::{NATIVE_S3_FORWARDED_ENV_VARS, wait_for_native_spanner_emulator};
use super::process::{
    LINUX_ESRCH, is_linux_proc_gone_error, parse_ps_stat_and_command, stop_process_with_timeouts,
};
use crate::state::{AuthMode, ManagedProcess};

use super::*;

#[test]
fn stop_managed_processes_skips_unrelated_live_process() {
    let _proc_guard = crate::lock_test_proc();
    let self_pid = std::process::id();
    let mut st = EnvState::new(
        "default",
        "memory",
        "native",
        "http://127.0.0.1:8080",
        None,
        AuthMode::None,
    );
    st.resources.processes.push(ManagedProcess::new(
        self_pid,
        "jj-server-marker-never-matches-unit-test",
    ));
    st.resources.pids.push(self_pid);
    let failures = stop_managed_processes(&st);
    assert!(
        failures.is_empty(),
        "expected no failures, got {failures:?}"
    );
}

#[test]
fn server_process_marker_matches_executable_basename_including_paths_with_spaces() {
    // Linux NUL-delimited `/proc/<pid>/cmdline`: paths with spaces before `jj-server` must match,
    // while paths with spaces after a `jj-server` directory component must NOT falsely match.
    let linux_server = process::parse_linux_proc_cmdline(
        b"/home/dev/my projects/jj-server/target/debug/jj-server\0--host=127.0.0.1\0--port=8080\0",
    )
    .unwrap();
    assert!(process::process_matches_marker(
        &linux_server,
        process::SERVER_PROCESS_MARKER,
    ));

    let linux_space_after_dir =
        process::parse_linux_proc_cmdline(b"/home/dev/jj-server work/target/debug/xtask\0--test\0")
            .unwrap();
    assert!(!process::process_matches_marker(
        &linux_space_after_dir,
        process::SERVER_PROCESS_MARKER,
    ));

    let linux_daemon = process::parse_linux_proc_cmdline(
        b"/home/dev/jj-server/target/debug/jj-server-daemon\0--listen\x00127.0.0.1:0\0",
    )
    .unwrap();
    assert!(!process::process_matches_marker(
        &linux_daemon,
        process::SERVER_PROCESS_MARKER,
    ));

    // Windows ExecutablePath + CommandLine (case-insensitive `.exe`).
    let win_server = process::parse_windows_process_info(
        "C:\\Users\\dev\\my jj-server\\jj-server.EXE\r\n\"C:\\Users\\dev\\my jj-server\\jj-server.EXE\" --port 8080\r\n",
    )
    .unwrap();
    assert!(process::process_matches_marker(
        &win_server,
        process::SERVER_PROCESS_MARKER,
    ));

    let win_xtask = process::parse_windows_process_info(
        "C:\\Users\\dev\\jj-server work\\xtask.exe\r\n\"C:\\Users\\dev\\jj-server work\\xtask.exe\"\r\n",
    )
    .unwrap();
    assert!(!process::process_matches_marker(
        &win_xtask,
        process::SERVER_PROCESS_MARKER,
    ));

    // Windows fallback when ExecutablePath is empty (emitted as blank first line by `[string]$null`).
    let win_fallback_server = process::parse_windows_process_info(
        "\r\n\"C:\\Users\\dev\\my jj-server\\jj-server.exe\" --port 8080\r\n",
    )
    .unwrap();
    assert!(process::process_matches_marker(
        &win_fallback_server,
        process::SERVER_PROCESS_MARKER,
    ));
    let win_fallback_xtask = process::parse_windows_process_info(
        "\r\n\"C:\\Users\\dev\\jj-server work\\xtask.exe\" --test\r\n",
    )
    .unwrap();
    assert!(!process::process_matches_marker(
        &win_fallback_xtask,
        process::SERVER_PROCESS_MARKER,
    ));

    // Non-server markers still match full command-line substrings (e.g. kubectl port-forward).
    let pf = process::parse_linux_proc_cmdline(
        b"/usr/bin/kubectl\0--context\0kind-jj-server-dev\0port-forward\0service/jj-server\08080:8080\0",
    )
    .unwrap();
    assert!(process::process_matches_marker(
        &pf,
        "port-forward service/jj-server",
    ));
    assert!(!process::process_matches_marker(
        &pf,
        process::SERVER_PROCESS_MARKER,
    ));
}

#[cfg(unix)]
#[test]
fn spawn_bg_logs_output_and_stop_managed_processes_terminates_matching_child() {
    let _proc_guard = crate::lock_test_proc();
    let tmp = tempfile::tempdir().unwrap();
    let log_path = tmp.path().join(".jj-server").join("dev.log");
    let mut child = spawn_bg_child(
        Path::new("sh"),
        ["-c", "echo native-server-booted; exec sleep 30"],
        &[],
        &log_path,
    )
    .unwrap();
    let pid = child.id();

    for _ in 0..200 {
        let logged = fs::read_to_string(&log_path).unwrap_or_default();
        let cmdline = process::inspect_process(pid)
            .unwrap()
            .map(|p| p.cmdline)
            .unwrap_or_default();
        if logged.contains("native-server-booted") && cmdline.contains("sleep") {
            break;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    let logged = fs::read_to_string(&log_path).unwrap();
    assert!(
        logged.contains("native-server-booted"),
        "unexpected log: {logged:?}"
    );

    let mut st = EnvState::new(
        "dev",
        "memory",
        "native",
        "http://127.0.0.1:8080",
        None,
        AuthMode::None,
    );
    st.resources
        .processes
        .push(ManagedProcess::new(pid, "sleep"));
    let failures = stop_managed_processes(&st);
    assert!(failures.is_empty(), "expected clean stop, got {failures:?}");
    let exit = child.wait().unwrap();
    assert!(!exit.success());
}

#[cfg(unix)]
#[test]
fn stop_process_escalates_to_sigkill_when_sigterm_is_ignored() {
    let _proc_guard = crate::lock_test_proc();
    let tmp = tempfile::tempdir().unwrap();
    let log_path = tmp.path().join(".jj-server").join("stubborn.log");
    let mut child = spawn_bg_child(
        Path::new("sh"),
        [
            "-c",
            "trap '' TERM; echo stubborn-ready; while true; do sleep 1; done",
        ],
        &[],
        &log_path,
    )
    .unwrap();
    let pid = child.id();

    for _ in 0..200 {
        let logged = fs::read_to_string(&log_path).unwrap_or_default();
        if logged.contains("stubborn-ready") {
            break;
        }
        std::thread::sleep(Duration::from_millis(10));
    }

    stop_process_with_timeouts(
        pid,
        &["stubborn-ready"],
        Duration::from_millis(150),
        Duration::from_secs(2),
    )
    .unwrap();
    let exit = child.wait().unwrap();
    assert!(!exit.success());
}

#[test]
fn resolve_bearer_token_prefers_recorded_and_filters_blank_env_tokens() {
    let tok = resolve_bearer_token_with(
        AuthMode::None,
        Some("  generated-secret  "),
        Some("env-secret".to_string()),
        || Ok("minted".to_string()),
    )
    .unwrap();
    assert_eq!(tok.as_deref(), Some("generated-secret"));

    let blank_none =
        resolve_bearer_token_with(AuthMode::None, None, Some("   \t\n ".to_string()), || {
            unreachable!("AuthMode::None must not mint")
        })
        .unwrap();
    assert_eq!(blank_none, None);

    let blank_mints = resolve_bearer_token_with(
        AuthMode::GcloudIdentityToken,
        Some("  "),
        Some("  ".to_string()),
        || Ok("minted-id-token".to_string()),
    )
    .unwrap();
    assert_eq!(blank_mints.as_deref(), Some("minted-id-token"));
}

#[test]
fn is_https_url_checks_scheme_case_insensitively() {
    assert!(is_https_url("https://example.run.app"));
    assert!(is_https_url("HTTPS://example.run.app"));
    assert!(is_https_url("HtTpS://example.run.app:443"));
    assert!(!is_https_url("http://127.0.0.1:8080"));
    assert!(!is_https_url("https:"));
}

#[test]
fn resolve_local_ports_rejects_zero_and_duplicate_multiregion_ports() {
    assert_eq!(
        resolve_local_ports(LocalMode::Sqlite, 8080, 8082).unwrap(),
        (8080, None)
    );
    assert_eq!(
        resolve_local_ports(LocalMode::Multiregion, 8080, 8082).unwrap(),
        (8081, Some(8082))
    );
    assert!(resolve_local_ports(LocalMode::Sqlite, 0, 8082).is_err());
    assert!(resolve_local_ports(LocalMode::Multiregion, 0, 8082).is_err());
    assert!(resolve_local_ports(LocalMode::Multiregion, 8080, 0).is_err());
    assert!(resolve_local_ports(LocalMode::Multiregion, 8080, 8081).is_err());
    assert!(resolve_local_ports(LocalMode::Multiregion, 9000, 9000).is_err());
}

#[test]
fn sanitize_server_env_marks_all_server_vars_removed() {
    let mut cmd = Command::new("jj-server");
    sanitize_server_env(&mut cmd);
    let removed: std::collections::HashSet<&OsStr> = cmd
        .get_envs()
        .filter_map(|(k, v)| v.is_none().then_some(k))
        .collect();
    for required in [
        "HOST",
        "PORT",
        "STORE_TYPE",
        "BLOB_STORE",
        "BLOB_PATH",
        "SQLITE_PATH",
        "POSTGRES_URL",
        "DATABASE_URL",
        "POSTGRES_MAX_CONNS",
        "POSTGRES_AUTO_MIGRATE",
        "POSTGRES_CA_CERT",
        "GCS_BUCKET",
        "GCS_ENDPOINT",
        "STORAGE_EMULATOR_HOST",
        "GCS_PEER_BUCKETS",
        "GCS_REPLICATION_RETRY_MS",
        "GCS_ASYNC_WRITE_FANOUT",
        "S3_BUCKET",
        "S3_ENDPOINT",
        "S3_LOCATION_ID",
        "S3_REGION",
        "AWS_REGION",
        "AWS_DEFAULT_REGION",
        "S3_ACCESS_KEY_ID",
        "AWS_ACCESS_KEY_ID",
        "S3_SECRET_ACCESS_KEY",
        "AWS_SECRET_ACCESS_KEY",
        "S3_SESSION_TOKEN",
        "AWS_SESSION_TOKEN",
        "S3_PATH_STYLE",
        "S3_AUTO_CREATE_BUCKET",
        "S3_PEER_BUCKETS",
        "LOCAL_PEER_BLOB_DIRS",
        "BLOB_CACHE_MB",
        "BLOB_CACHE_BYTES",
        "BLOB_LOCATION_ID",
        "INLINE_BLOB_THRESHOLD_BYTES",
        "SERVER_PROJECT_CACHE_ENTRIES",
        "STREAM_SPILL_BUDGET_MB",
        "SPILL_DIR",
        "SPANNER_DATABASE",
        "SPANNER_ENDPOINT",
        "SPANNER_EMULATOR",
        "SPANNER_EMULATOR_HOST",
        "SPANNER_EMULATOR_REST_HOST",
        "SPANNER_OMNI",
        "SPANNER_OMNI_ENDPOINT",
        "SPANNER_AUTO_MIGRATE",
        "JJ_SERVER_AUTH_TOKEN",
        "JJ_SERVER_AUTH_TOKEN_FILE",
        "JJ_SERVER_ALLOW_UNAUTHENTICATED",
        "JJ_SERVER_AUTH_OIDC_ISSUER",
        "JJ_SERVER_AUTH_OIDC_AUDIENCE",
        "JJ_SERVER_AUTH_OIDC_JWKS_URI",
        "JJ_SERVER_AUTH_OIDC_CA_CERT",
        "JJ_SERVER_AUTH_ENFORCE_ACTOR_REPO_SUFFIX",
        "JJ_SERVER_AUTH_K8S_TOKENREVIEW_URL",
        "JJ_SERVER_AUTH_K8S_TOKENREVIEW_AUD",
        "JJ_SERVER_AUTH_K8S_CA_CERT",
        "JJ_SERVER_AUTH_K8S_SA_TOKEN_FILE",
        "JJ_SERVER_AUTH_K8S_ALLOWED_SERVICE_ACCOUNTS",
        "METRICS_LISTEN",
        "K_SERVICE",
        "RECONCILE_BYPASS_REPOS",
        "RECONCILE_QUARANTINE_REPOS",
        "DEFAULT_RPC_TIMEOUT_SECS",
        "DEFAULT_STREAM_RPC_TIMEOUT_SECS",
        "MIGRATE_ONLY",
    ] {
        assert!(
            removed.contains(OsStr::new(required)),
            "expected {required} to be cleared"
        );
    }
    assert!(
        NATIVE_S3_FORWARDED_ENV_VARS.contains(&"S3_LOCATION_ID"),
        "expected S3_LOCATION_ID to be forwarded in native Postgres+S3 mode"
    );
    for forwarded in NATIVE_S3_FORWARDED_ENV_VARS {
        assert!(
            removed.contains(OsStr::new(forwarded)),
            "expected forwarded S3 var {forwarded} to also be sanitized"
        );
    }

    // Verify 100% parity with `testutils::SANITIZED_SERVER_ENV_VARS`.
    let testutils_src =
        fs::read_to_string(crate::state::workspace_root().join("testutils/src/lib.rs")).unwrap();
    let start = testutils_src
        .find("pub const SANITIZED_SERVER_ENV_VARS")
        .expect("SANITIZED_SERVER_ENV_VARS constant in testutils/src/lib.rs");
    let block = &testutils_src[start..];
    let end = block
        .find("];")
        .expect("closing ]; for SANITIZED_SERVER_ENV_VARS");
    let mut parsed_count = 0usize;
    for line in block[..end].lines().skip(1) {
        let trimmed = line.trim().trim_end_matches(',');
        if let Some(var) = trimmed.strip_prefix('"').and_then(|s| s.strip_suffix('"')) {
            parsed_count += 1;
            assert!(
                removed.contains(OsStr::new(var)),
                "xtask SERVER_SANITIZED_ENV_VARS is missing `{var}` from testutils::SANITIZED_SERVER_ENV_VARS"
            );
        }
    }
    assert!(
        parsed_count >= 50,
        "expected at least 50 sanitized vars in testutils/src/lib.rs, found {parsed_count}"
    );
}

#[test]
fn third_party_container_images_are_pinned_across_xtask_compose_and_k8s_manifests() {
    let root = crate::state::workspace_root();
    let pinned = [
        POSTGRES_IMAGE,
        MINIO_IMAGE,
        SPANNER_EMULATOR_IMAGE,
        FAKE_GCS_SERVER_IMAGE,
    ];
    for img in pinned {
        assert!(
            !img.ends_with(":latest"),
            "third-party image must never use :latest: {img}"
        );
    }
    assert_eq!(
        SPANNER_EMULATOR_IMAGE,
        "gcr.io/cloud-spanner-emulator/emulator:1.5.59"
    );
    assert_eq!(
        FAKE_GCS_SERVER_IMAGE,
        "docker.io/fsouza/fake-gcs-server:1.56.1"
    );
    assert_eq!(
        MINIO_IMAGE,
        "cgr.dev/chainguard/minio@sha256:b288eaa709ba2f799a39e9a8ceda71a08fabf90109b12c90badba9afff29485c"
    );

    let compose = fs::read_to_string(root.join("compose.yaml")).unwrap();
    assert!(
        !compose.contains(":latest"),
        "compose.yaml must not use :latest"
    );
    for img in pinned {
        assert!(
            compose.contains(img),
            "compose.yaml missing pinned image {img}"
        );
    }

    let k8s_pg = fs::read_to_string(root.join("deploy/k8s/postgres.yaml")).unwrap();
    assert!(!k8s_pg.contains(":latest"));
    assert!(k8s_pg.contains(POSTGRES_IMAGE));
    assert!(k8s_pg.contains(MINIO_IMAGE));

    for rel in ["deploy/k8s/spanner.yaml", "deploy/k8s/multiregion.yaml"] {
        let body = fs::read_to_string(root.join(rel)).unwrap();
        assert!(!body.contains(":latest"), "{rel} must not use :latest");
        assert!(
            body.contains(SPANNER_EMULATOR_IMAGE),
            "{rel} missing pinned Spanner emulator image"
        );
        assert!(
            body.contains(FAKE_GCS_SERVER_IMAGE),
            "{rel} missing pinned fake-gcs-server image"
        );
    }
}

#[test]
fn is_linux_proc_gone_error_matches_not_found_and_esrch() {
    assert!(is_linux_proc_gone_error(&std::io::Error::from(
        std::io::ErrorKind::NotFound
    )));
    assert!(is_linux_proc_gone_error(
        &std::io::Error::from_raw_os_error(LINUX_ESRCH)
    ));
    assert!(!is_linux_proc_gone_error(&std::io::Error::from(
        std::io::ErrorKind::PermissionDenied
    )));
}

#[tokio::test]
async fn https_health_endpoint_installs_crypto_provider_and_unbrackets_ipv6() {
    let ep = build_health_endpoint("https://[::1]:50051")
        .expect("https://[::1]:50051 should configure TLS cleanly");
    assert_eq!(ep.uri().host(), Some("[::1]"));
    let _lazy = ep.connect_lazy();

    let listener = std::net::TcpListener::bind(("127.0.0.1", 0)).unwrap();
    let port = listener.local_addr().unwrap().port();
    drop(listener);

    let err = check_grpc_health_with_token(&format!("https://127.0.0.1:{port}"), None)
        .await
        .expect_err("closed local HTTPS port should return a transport error without panicking");
    assert!(!err.to_string().is_empty());
}

#[test]
fn ensure_loopback_port_free_detects_bound_port_and_succeeds_after_drop() {
    let _proc_guard = crate::lock_test_proc();
    assert!(ensure_loopback_port_free(0).is_err());
    let listener = std::net::TcpListener::bind(("127.0.0.1", 0)).unwrap();
    let port = listener.local_addr().unwrap().port();
    assert!(ensure_loopback_port_free(port).is_err());
    drop(listener);
    assert!(ensure_loopback_port_free(port).is_ok());
}

#[test]
fn parse_ps_stat_and_command_ignores_zombies_and_empty_output() {
    assert_eq!(parse_ps_stat_and_command("Z+ (sleep)\n"), None);
    assert_eq!(parse_ps_stat_and_command("Z (jj-server)\n"), None);
    assert_eq!(parse_ps_stat_and_command("  Z+   (sleep)  \n"), None);
    assert_eq!(
        parse_ps_stat_and_command("S  /usr/bin/sleep 60\n"),
        Some("/usr/bin/sleep 60".to_string())
    );
    assert_eq!(
        parse_ps_stat_and_command("  S+   /usr/local/bin/jj-server --port=8080  \n"),
        Some("/usr/local/bin/jj-server --port=8080".to_string())
    );
    assert_eq!(parse_ps_stat_and_command(""), None);
    assert_eq!(parse_ps_stat_and_command("   \n  "), None);
    assert_eq!(parse_ps_stat_and_command("S   \n"), None);
}

#[test]
fn resolve_spanner_emulator_endpoints_ignores_blank_host_and_rest_vars() {
    assert_eq!(resolve_spanner_emulator_endpoints(None, None), None);
    assert_eq!(
        resolve_spanner_emulator_endpoints(Some("   ".to_string()), None),
        None
    );
    assert_eq!(
        resolve_spanner_emulator_endpoints(
            Some(" 127.0.0.1:9010 ".to_string()),
            Some("   \t ".to_string()),
        ),
        Some((
            "127.0.0.1:9010".to_string(),
            "http://127.0.0.1:9020".to_string()
        ))
    );
    assert_eq!(
        resolve_spanner_emulator_endpoints(
            Some("127.0.0.1:9010".to_string()),
            Some(" http://127.0.0.1:19020 ".to_string()),
        ),
        Some((
            "127.0.0.1:9010".to_string(),
            "http://127.0.0.1:19020".to_string()
        ))
    );
}

#[test]
fn prepare_local_up_validates_ports_driver_and_native_env_upfront() {
    // Duplicate multiregion ports fail before driver or teardown.
    assert!(
        prepare_local_up_with(
            LocalMode::Multiregion,
            LocalDriver::Auto,
            ContainerRuntimeChoice::Auto,
            8080,
            8081,
            |_| Ok("docker".to_string()),
            |_| None,
        )
        .is_err()
    );

    // Explicit container driver fails upfront when no container runtime is available.
    let err = prepare_local_up_with(
        LocalMode::Sqlite,
        LocalDriver::Container,
        ContainerRuntimeChoice::Auto,
        8080,
        8082,
        |_| Err("no running docker/podman".into()),
        |_| None,
    )
    .unwrap_err();
    assert!(err.to_string().contains("no running docker/podman"));

    // Native Postgres requires POSTGRES_URL or DATABASE_URL upfront.
    let err = prepare_local_up_with(
        LocalMode::Postgres,
        LocalDriver::Native,
        ContainerRuntimeChoice::Auto,
        8080,
        8082,
        |_| unreachable!("native driver must not probe container runtime"),
        |_| None,
    )
    .unwrap_err();
    assert!(err.to_string().contains("POSTGRES_URL"));

    let pg_plan = prepare_local_up_with(
        LocalMode::Postgres,
        LocalDriver::Native,
        ContainerRuntimeChoice::Auto,
        8080,
        8082,
        |_| unreachable!(),
        |k| (k == "DATABASE_URL").then(|| "postgres://jj:jj@127.0.0.1/db".to_string()),
    )
    .unwrap();
    assert_eq!(
        pg_plan,
        LocalUpPlan {
            mode: LocalMode::Postgres,
            primary_port: 8080,
            peer_port: None,
            target: LocalUpTarget::Native {
                native_pg_url: Some("postgres://jj:jj@127.0.0.1/db".to_string()),
                native_spanner: None,
            },
        }
    );

    // Native Spanner fails upfront when neither SPANNER_EMULATOR_HOST nor emulator dir exists.
    let err = prepare_local_up_with(
        LocalMode::Spanner,
        LocalDriver::Native,
        ContainerRuntimeChoice::Auto,
        8080,
        8082,
        |_| unreachable!(),
        |_| None,
    )
    .unwrap_err();
    assert!(err.to_string().contains("SPANNER_EMULATOR_HOST"));
}

#[cfg(unix)]
#[test]
fn wait_until_healthy_with_containers_fails_fast_when_container_exits() {
    use std::os::unix::fs::PermissionsExt;
    let _proc_guard = crate::lock_test_proc();
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let tmp = tempfile::tempdir().unwrap();
    let fake_rt = tmp.path().join("fake-docker.sh");
    fs::write(
        &fake_rt,
        r#"#!/bin/sh
if [ "$1" = "inspect" ]; then
  if [ "$4" = "jj-server-dev-server" ]; then
echo "false"
  else
echo "true"
  fi
  exit 0
fi
exit 1
"#,
    )
    .unwrap();
    fs::set_permissions(&fake_rt, fs::Permissions::from_mode(0o755)).unwrap();

    let listener = std::net::TcpListener::bind(("127.0.0.1", 0)).unwrap();
    let unused_port = listener.local_addr().unwrap().port();
    drop(listener);

    let started = Instant::now();
    let err = rt
        .block_on(wait_until_healthy_with_containers_poll(
            &format!("http://127.0.0.1:{unused_port}"),
            AuthMode::None,
            None,
            Duration::from_secs(10),
            Duration::from_millis(20),
            &fake_rt,
            &[
                "jj-server-dev-spanner".to_string(),
                "jj-server-dev-server".to_string(),
            ],
        ))
        .unwrap_err();
    assert!(
        started.elapsed() < Duration::from_secs(3),
        "expected immediate fail-fast on exited container, took {:?}",
        started.elapsed()
    );
    let msg = err.to_string();
    assert!(
        msg.contains("jj-server-dev-server") && msg.contains("logs jj-server-dev-server"),
        "unexpected error: {msg}"
    );
}

#[cfg(unix)]
#[test]
fn wait_for_native_spanner_emulator_fails_fast_on_exit_and_reaps_on_timeout() {
    let _proc_guard = crate::lock_test_proc();
    let tmp = tempfile::tempdir().unwrap();
    let log_path = tmp.path().join("emu.log");

    let l1 = std::net::TcpListener::bind(("127.0.0.1", 0)).unwrap();
    let p1 = l1.local_addr().unwrap().port();
    let l2 = std::net::TcpListener::bind(("127.0.0.1", 0)).unwrap();
    let p2 = l2.local_addr().unwrap().port();
    drop(l1);
    drop(l2);
    let grpc_addr = std::net::SocketAddr::from(([127, 0, 0, 1], p1));
    let rest_addr = std::net::SocketAddr::from(([127, 0, 0, 1], p2));

    // Immediate crash fails fast with exit status and log path.
    let mut crashing = spawn_bg_child(Path::new("sh"), ["-c", "exit 7"], &[], &log_path).unwrap();
    let started = Instant::now();
    let err = wait_for_native_spanner_emulator(
        &mut crashing,
        grpc_addr,
        rest_addr,
        Duration::from_secs(10),
        &log_path,
    )
    .unwrap_err();
    assert!(
        started.elapsed() < Duration::from_secs(3),
        "expected fast failure on exit, took {:?}",
        started.elapsed()
    );
    let msg = err.to_string();
    assert!(
        msg.contains("exited during startup") && msg.contains(&log_path.display().to_string()),
        "unexpected crash error: {msg}"
    );

    // Non-listening process times out, is terminated, and is reaped without leaving a zombie.
    let mut hanging =
        spawn_bg_child(Path::new("sh"), ["-c", "exec sleep 30"], &[], &log_path).unwrap();
    let hanging_pid = hanging.id();
    let err = wait_for_native_spanner_emulator(
        &mut hanging,
        grpc_addr,
        rest_addr,
        Duration::from_millis(150),
        &log_path,
    )
    .unwrap_err();
    assert!(
        err.to_string().contains("did not listen"),
        "unexpected timeout error: {err}"
    );
    assert!(
        process::inspect_process(hanging_pid).unwrap().is_none(),
        "timed-out emulator process (PID {hanging_pid}) should be terminated and reaped"
    );
}

#[cfg(unix)]
#[test]
fn wait_for_container_ports_retries_past_proxy_eof_and_503_for_spanner_and_gcs() {
    use std::os::unix::fs::PermissionsExt;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

    let _proc_guard = crate::lock_test_proc();
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let tmp = tempfile::tempdir().unwrap();

    rt.block_on(async {
        // Spanner emulator mock: gRPC (HTTP/2 SETTINGS) + REST (HTTP/1.0 GET -> 503 -> 200),
        // both dropping the first TCP connection immediately like `docker-proxy`/`rootlessport`.
        let grpc_listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
            .await
            .unwrap();
        let grpc_port = grpc_listener.local_addr().unwrap().port();
        let rest_listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
            .await
            .unwrap();
        let rest_port = rest_listener.local_addr().unwrap().port();

        let grpc_hits = Arc::new(AtomicUsize::new(0));
        let rest_hits = Arc::new(AtomicUsize::new(0));
        let grpc_hits_srv = Arc::clone(&grpc_hits);
        let rest_hits_srv = Arc::clone(&rest_hits);

        let grpc_task = tokio::spawn(async move {
            // Connection 1: proxy accepts and immediately closes without replying.
            let (s1, _) = grpc_listener.accept().await.unwrap();
            grpc_hits_srv.fetch_add(1, Ordering::SeqCst);
            drop(s1);

            // Connection 2: verify HTTP/2 preface + SETTINGS frame and reply with server SETTINGS.
            let (mut s2, _) = grpc_listener.accept().await.unwrap();
            grpc_hits_srv.fetch_add(1, Ordering::SeqCst);
            let mut req = [0u8; 33];
            s2.read_exact(&mut req).await.unwrap();
            assert_eq!(
                &req,
                b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n\x00\x00\x00\x04\x00\x00\x00\x00\x00"
            );
            s2.write_all(&[0, 0, 0, 4, 0, 0, 0, 0, 0]).await.unwrap();
            s2.flush().await.unwrap();
        });

        let rest_task = tokio::spawn(async move {
            // Connection 1: proxy accepts and immediately closes without replying.
            let (s1, _) = rest_listener.accept().await.unwrap();
            rest_hits_srv.fetch_add(1, Ordering::SeqCst);
            drop(s1);

            // Connection 2: gateway_main answers HTTP 503 while emulator_main is still booting.
            let (mut s2, _) = rest_listener.accept().await.unwrap();
            rest_hits_srv.fetch_add(1, Ordering::SeqCst);
            let mut buf = [0u8; 256];
            let n = s2.read(&mut buf).await.unwrap();
            let req = String::from_utf8_lossy(&buf[..n]);
            assert!(
                req.starts_with("GET /v1/projects/local-project/instances HTTP/1.0\r\n"),
                "unexpected Spanner REST probe request: {req:?}"
            );
            s2.write_all(b"HTTP/1.0 503 Service Unavailable\r\n\r\n")
                .await
                .unwrap();
            drop(s2);

            // Connection 3: emulator ready -> HTTP 200.
            let (mut s3, _) = rest_listener.accept().await.unwrap();
            rest_hits_srv.fetch_add(1, Ordering::SeqCst);
            let _ = s3.read(&mut buf).await.unwrap();
            s3.write_all(b"HTTP/1.0 200 OK\r\n\r\n{\"instances\":[]}")
                .await
                .unwrap();
        });

        let fake_spanner_rt = tmp.path().join("fake-docker-spanner.sh");
        fs::write(
            &fake_spanner_rt,
            format!(
                r#"#!/bin/sh
if [ "$1" = "inspect" ]; then
  echo "true"
  exit 0
fi
if [ "$1" = "port" ]; then
  case "$3" in
    9010/tcp) echo "127.0.0.1:{grpc_port}"; exit 0 ;;
    9020/tcp) echo "127.0.0.1:{rest_port}"; exit 0 ;;
  esac
fi
exit 1
"#
            ),
        )
        .unwrap();
        fs::set_permissions(&fake_spanner_rt, fs::Permissions::from_mode(0o755)).unwrap();

        wait_for_container_ports_with_bin(
            &fake_spanner_rt,
            "Cloud Spanner emulator",
            "jj-server-dev-spanner",
            &[
                ("9010/tcp", ContainerPortProbe::Http2Settings),
                (
                    "9020/tcp",
                    ContainerPortProbe::Http10Get200 {
                        path: "/v1/projects/local-project/instances",
                        close: false,
                    },
                ),
            ],
            Duration::from_secs(5),
            Duration::from_millis(15),
        )
        .await
        .unwrap();

        grpc_task.await.unwrap();
        rest_task.await.unwrap();
        assert_eq!(grpc_hits.load(Ordering::SeqCst), 2);
        assert_eq!(rest_hits.load(Ordering::SeqCst), 3);

        // GCS emulator mock: proxy EOF -> HTTP 503 -> HTTP 200.
        let gcs_listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
            .await
            .unwrap();
        let gcs_port = gcs_listener.local_addr().unwrap().port();
        let gcs_hits = Arc::new(AtomicUsize::new(0));
        let gcs_hits_srv = Arc::clone(&gcs_hits);

        let gcs_task = tokio::spawn(async move {
            let (s1, _) = gcs_listener.accept().await.unwrap();
            gcs_hits_srv.fetch_add(1, Ordering::SeqCst);
            drop(s1);

            let (mut s2, _) = gcs_listener.accept().await.unwrap();
            gcs_hits_srv.fetch_add(1, Ordering::SeqCst);
            let mut buf = [0u8; 256];
            let n = s2.read(&mut buf).await.unwrap();
            let req = String::from_utf8_lossy(&buf[..n]);
            assert!(
                req.starts_with("GET /storage/v1/b HTTP/1.0\r\n")
                    && req.contains("Connection: close\r\n"),
                "unexpected GCS probe request: {req:?}"
            );
            s2.write_all(b"HTTP/1.0 503 Service Unavailable\r\n\r\n")
                .await
                .unwrap();
            drop(s2);

            let (mut s3, _) = gcs_listener.accept().await.unwrap();
            gcs_hits_srv.fetch_add(1, Ordering::SeqCst);
            let _ = s3.read(&mut buf).await.unwrap();
            s3.write_all(b"HTTP/1.0 200 OK\r\n\r\n{\"kind\":\"storage#buckets\"}")
                .await
                .unwrap();
        });

        let fake_gcs_rt = tmp.path().join("fake-docker-gcs.sh");
        fs::write(
            &fake_gcs_rt,
            format!(
                r#"#!/bin/sh
if [ "$1" = "inspect" ]; then
  echo "true"
  exit 0
fi
if [ "$1" = "port" ] && [ "$3" = "4443/tcp" ]; then
  echo "127.0.0.1:{gcs_port}"
  exit 0
fi
exit 1
"#
            ),
        )
        .unwrap();
        fs::set_permissions(&fake_gcs_rt, fs::Permissions::from_mode(0o755)).unwrap();

        wait_for_container_ports_with_bin(
            &fake_gcs_rt,
            "Cloud Storage emulator",
            "jj-server-dev-gcs",
            &[(
                "4443/tcp",
                ContainerPortProbe::Http10Get200 {
                    path: "/storage/v1/b",
                    close: true,
                },
            )],
            Duration::from_secs(5),
            Duration::from_millis(15),
        )
        .await
        .unwrap();

        gcs_task.await.unwrap();
        assert_eq!(gcs_hits.load(Ordering::SeqCst), 3);
    });
}

#[cfg(unix)]
#[test]
fn wait_for_container_ports_fails_fast_when_container_exits() {
    use std::os::unix::fs::PermissionsExt;

    let _proc_guard = crate::lock_test_proc();
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let tmp = tempfile::tempdir().unwrap();

    // Case 1: Container already exited before `<rt> port` is called.
    let fake_already_dead = tmp.path().join("fake-dead.sh");
    fs::write(
        &fake_already_dead,
        "#!/bin/sh\nif [ \"$1\" = \"inspect\" ]; then echo \"false\"; exit 0; fi\nexit 1\n",
    )
    .unwrap();
    fs::set_permissions(&fake_already_dead, fs::Permissions::from_mode(0o755)).unwrap();

    let started = Instant::now();
    let err = rt
        .block_on(wait_for_container_ports_with_bin(
            &fake_already_dead,
            "Cloud Spanner emulator",
            "jj-server-dev-spanner",
            &[
                ("9010/tcp", ContainerPortProbe::Http2Settings),
                (
                    "9020/tcp",
                    ContainerPortProbe::Http10Get200 {
                        path: "/v1/projects/local-project/instances",
                        close: false,
                    },
                ),
            ],
            Duration::from_secs(10),
            Duration::from_millis(20),
        ))
        .unwrap_err();
    assert!(
        started.elapsed() < Duration::from_secs(3),
        "expected fast failure when container exited, took {:?}",
        started.elapsed()
    );
    let msg = err.to_string();
    assert!(
        msg.contains("jj-server-dev-spanner") && msg.contains("exited before becoming ready"),
        "unexpected error: {msg}"
    );

    // Case 2: Container exits right before `<rt> port` succeeds (first `inspect` sees true,
    // `port` fails because container died, follow-up `inspect` sees false).
    let inspect_count = tmp.path().join("inspect-count");
    let fake_race_dead = tmp.path().join("fake-race-dead.sh");
    fs::write(
        &fake_race_dead,
        format!(
            r#"#!/bin/sh
if [ "$1" = "inspect" ]; then
  n=0
  [ -f "{cnt}" ] && n="$(cat "{cnt}")"
  n=$((n + 1))
  echo "$n" > "{cnt}"
  if [ "$n" -eq 1 ]; then
    echo "true"
  else
    echo "false"
  fi
  exit 0
fi
if [ "$1" = "port" ]; then
  echo "Error: container is not running" >&2
  exit 1
fi
exit 1
"#,
            cnt = inspect_count.display(),
        ),
    )
    .unwrap();
    fs::set_permissions(&fake_race_dead, fs::Permissions::from_mode(0o755)).unwrap();

    let started = Instant::now();
    let err = rt
        .block_on(wait_for_container_ports_with_bin(
            &fake_race_dead,
            "Cloud Storage emulator",
            "jj-server-dev-gcs",
            &[(
                "4443/tcp",
                ContainerPortProbe::Http10Get200 {
                    path: "/storage/v1/b",
                    close: true,
                },
            )],
            Duration::from_secs(10),
            Duration::from_millis(20),
        ))
        .unwrap_err();
    assert!(
        started.elapsed() < Duration::from_secs(3),
        "expected fast failure when container exited before `port`, took {:?}",
        started.elapsed()
    );
    let msg = err.to_string();
    assert!(
        msg.contains("jj-server-dev-gcs") && msg.contains("exited before becoming ready"),
        "unexpected error: {msg}"
    );
}

#[cfg(unix)]
#[test]
fn wait_for_container_ports_times_out_on_closed_and_proxy_eof_ports() {
    use std::os::unix::fs::PermissionsExt;

    let _proc_guard = crate::lock_test_proc();
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let tmp = tempfile::tempdir().unwrap();

    // Case 1: Port never binds (connection refused).
    let unused = std::net::TcpListener::bind(("127.0.0.1", 0)).unwrap();
    let unused_port = unused.local_addr().unwrap().port();
    drop(unused);

    let fake_rt = tmp.path().join("fake-timeout.sh");
    fs::write(
        &fake_rt,
        format!(
            r#"#!/bin/sh
if [ "$1" = "inspect" ]; then
  echo "true"
  exit 0
fi
if [ "$1" = "port" ]; then
  echo "127.0.0.1:{unused_port}"
  exit 0
fi
exit 1
"#
        ),
    )
    .unwrap();
    fs::set_permissions(&fake_rt, fs::Permissions::from_mode(0o755)).unwrap();

    let err = rt
        .block_on(wait_for_container_ports_with_bin(
            &fake_rt,
            "Cloud Storage emulator",
            "jj-server-dev-gcs",
            &[(
                "4443/tcp",
                ContainerPortProbe::Http10Get200 {
                    path: "/storage/v1/b",
                    close: true,
                },
            )],
            Duration::from_millis(150),
            Duration::from_millis(20),
        ))
        .unwrap_err();
    let msg = err.to_string();
    assert!(
        msg.contains("timed out")
            && msg.contains("jj-server-dev-gcs")
            && msg.contains("4443/tcp")
            && msg.contains(&format!("127.0.0.1:{unused_port}"))
            && msg.contains("logs jj-server-dev-gcs"),
        "unexpected timeout error: {msg}"
    );

    // Case 2: Listener accepts TCP connections and closes immediately (simulating a port
    // forwarder whose container backend never starts) -> must time out rather than succeed.
    rt.block_on(async {
        let eof_listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
            .await
            .unwrap();
        let eof_port = eof_listener.local_addr().unwrap().port();
        let acceptor = tokio::spawn(async move {
            while let Ok((stream, _)) = eof_listener.accept().await {
                drop(stream);
            }
        });

        let fake_eof_rt = tmp.path().join("fake-eof.sh");
        fs::write(
            &fake_eof_rt,
            format!(
                r#"#!/bin/sh
if [ "$1" = "inspect" ]; then
  echo "true"
  exit 0
fi
if [ "$1" = "port" ]; then
  echo "127.0.0.1:{eof_port}"
  exit 0
fi
exit 1
"#
            ),
        )
        .unwrap();
        fs::set_permissions(&fake_eof_rt, fs::Permissions::from_mode(0o755)).unwrap();

        let err = wait_for_container_ports_with_bin(
            &fake_eof_rt,
            "Cloud Storage emulator",
            "jj-server-dev-gcs",
            &[(
                "4443/tcp",
                ContainerPortProbe::Http10Get200 {
                    path: "/storage/v1/b",
                    close: true,
                },
            )],
            Duration::from_millis(200),
            Duration::from_millis(20),
        )
        .await
        .unwrap_err();
        acceptor.abort();
        let msg = err.to_string();
        assert!(
            msg.contains("timed out")
                && msg.contains("jj-server-dev-gcs")
                && msg.contains("4443/tcp")
                && (msg.contains("empty HTTP response")
                    || msg.contains("reset")
                    || msg.contains("Broken pipe")),
            "unexpected proxy-EOF timeout error: {msg}"
        );
    });
}
