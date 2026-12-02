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

use std::fs;

#[tokio::test]
async fn test_batched_dirty_commit_direct_and_legacy_opt_out() {
    let workspace = testutils::TestWorkspace::init().await;
    let repo_path = workspace.repo_path();

    // Create multiple small files across nested directories plus a >1 MiB file (WriteFileStream
    // bypass) and commit with default-on batching.
    fs::create_dir_all(repo_path.join("a/b/c")).unwrap();
    fs::write(repo_path.join("root.txt"), "root content\n").unwrap();
    fs::write(repo_path.join("a/one.txt"), "one\n").unwrap();
    fs::write(repo_path.join("a/b/two.txt"), "two\n").unwrap();
    fs::write(repo_path.join("a/b/c/three.txt"), "three\n").unwrap();
    let large_payload = vec![b'L'; 1_200_000];
    fs::write(repo_path.join("a/large.bin"), &large_payload).unwrap();

    workspace
        .jj_cmd()
        .args(["commit", "-m", "batched dirty commit"])
        .assert()
        .success();

    workspace
        .jj_cmd()
        .args(["log", "--no-graph", "-r", "@-", "-T", "description"])
        .assert()
        .success()
        .stdout("batched dirty commit\n");

    workspace
        .jj_cmd()
        .args(["file", "show", "-r", "@-", "a/b/c/three.txt"])
        .assert()
        .success()
        .stdout("three\n");

    let large_out = workspace
        .jj_cmd()
        .args(["file", "show", "-r", "@-", "a/large.bin"])
        .output()
        .unwrap();
    assert!(large_out.status.success());
    assert_eq!(large_out.stdout, large_payload);

    // Verify opt-out via JJ_SERVER_BATCH_WRITES=0 still works identically.
    fs::write(repo_path.join("a/b/four.txt"), "four\n").unwrap();
    workspace
        .jj_cmd()
        .env("JJ_SERVER_BATCH_WRITES", "0")
        .args(["commit", "-m", "unbatched dirty commit"])
        .assert()
        .success();

    workspace
        .jj_cmd()
        .args(["file", "show", "-r", "@-", "a/b/four.txt"])
        .assert()
        .success()
        .stdout("four\n");

    // Verify --no-integrate-operation flushes unpublished objects/ops before UpdateWorkspace
    // and CLI exit, with zero workspace-sync warnings and readable state at the unpublished op.
    fs::write(repo_path.join("unpub.txt"), "unpublished\n").unwrap();
    let unpub_out = workspace
        .jj_cmd()
        .args(["--no-integrate-operation", "describe", "-m", "unpub desc"])
        .output()
        .unwrap();
    assert!(
        unpub_out.status.success(),
        "unpub describe failed: {}",
        String::from_utf8_lossy(&unpub_out.stderr)
    );
    let unpub_stderr = String::from_utf8_lossy(&unpub_out.stderr);
    assert!(
        !unpub_stderr.contains("failed to sync working-copy"),
        "UpdateWorkspace should not warn on unpublished op flush: {unpub_stderr}"
    );
    let unpub_op_id = unpub_stderr
        .lines()
        .filter_map(|line| {
            line.strip_prefix(
                "Operation left uncommitted because --no-integrate-operation was requested: ",
            )
        })
        .next_back()
        .unwrap_or_else(|| {
            panic!("jj should print unpublished operation ID; stderr:\n{unpub_stderr}")
        })
        .trim()
        .to_string();
    workspace
        .jj_cmd()
        .args([
            "--ignore-working-copy",
            "--at-op",
            &unpub_op_id,
            "file",
            "show",
            "-r",
            "@",
            "unpub.txt",
        ])
        .assert()
        .success()
        .stdout("unpublished\n");
}

#[tokio::test]
async fn test_batched_dirty_commit_via_daemon() {
    let workspace = testutils::TestWorkspace::init().await;
    let repo_path = workspace.repo_path();
    let daemon_tmp = tempfile::tempdir().unwrap();
    let daemon_dir = daemon_tmp.path().join("d");
    let xdg_dir = daemon_tmp.path().join("x");
    fs::create_dir_all(&daemon_dir).unwrap();
    fs::create_dir_all(&xdg_dir).unwrap();

    fs::create_dir_all(repo_path.join("pkg/sub")).unwrap();
    fs::write(repo_path.join("pkg/a.txt"), "daemon-a\n").unwrap();
    fs::write(repo_path.join("pkg/sub/b.txt"), "daemon-b\n").unwrap();

    workspace
        .jj_cmd()
        .env("JJ_SERVER_USE_DAEMON", "1")
        .env("JJ_SERVER_DAEMON_DIR", &daemon_dir)
        .env("JJ_SERVER_DAEMON_CONFIG", xdg_dir.join("daemon.toml"))
        .env("JJ_SERVER_DAEMON_BIN", testutils::daemon_binary_path())
        .env("JJ_SERVER_DAEMON_IDLE_SECS", "30")
        .args(["commit", "-m", "daemon batched commit"])
        .assert()
        .success();

    workspace
        .jj_cmd()
        .env("JJ_SERVER_USE_DAEMON", "1")
        .env("JJ_SERVER_DAEMON_DIR", &daemon_dir)
        .env("JJ_SERVER_DAEMON_CONFIG", xdg_dir.join("daemon.toml"))
        .env("JJ_SERVER_DAEMON_BIN", testutils::daemon_binary_path())
        .env("JJ_SERVER_DAEMON_IDLE_SECS", "30")
        .args(["file", "show", "-r", "@-", "pkg/sub/b.txt"])
        .assert()
        .success()
        .stdout("daemon-b\n");

    let _ = workspace
        .jj_cmd()
        .env("JJ_SERVER_USE_DAEMON", "1")
        .env("JJ_SERVER_DAEMON_DIR", &daemon_dir)
        .env("JJ_SERVER_DAEMON_CONFIG", xdg_dir.join("daemon.toml"))
        .env("JJ_SERVER_DAEMON_BIN", testutils::daemon_binary_path())
        .args(["server", "daemon", "stop"])
        .output();
}

#[tokio::test]
async fn test_no_integrate_operation_flushes_announced_snapshot_on_nonzero_exit() {
    let workspace = testutils::TestWorkspace::init().await;
    let repo_path = workspace.repo_path();

    fs::write(repo_path.join("dirty_on_err.txt"), "dirty snapshot\n").unwrap();
    let out = workspace
        .jj_cmd()
        .args(["--no-integrate-operation", "log", "-r", "nonexistent"])
        .output()
        .unwrap();
    assert!(
        !out.status.success(),
        "log -r nonexistent should exit non-zero"
    );
    let stderr = String::from_utf8_lossy(&out.stderr);
    let op_id = stderr
        .lines()
        .filter_map(|line| {
            line.strip_prefix(
                "Snapshot operation left uncommitted because --no-integrate-operation was requested: ",
            )
            .or_else(|| {
                line.strip_prefix(
                    "Operation left uncommitted because --no-integrate-operation was requested: ",
                )
            })
        })
        .next_back()
        .unwrap_or_else(|| {
            panic!("jj should print unpublished snapshot operation ID; stderr:\n{stderr}")
        })
        .trim()
        .to_string();

    workspace
        .jj_cmd()
        .args(["--ignore-working-copy", "--at-op", &op_id, "log"])
        .assert()
        .success();

    workspace
        .jj_cmd()
        .args([
            "--ignore-working-copy",
            "--at-op",
            &op_id,
            "file",
            "show",
            "-r",
            "@",
            "dirty_on_err.txt",
        ])
        .assert()
        .success()
        .stdout("dirty snapshot\n");
}
