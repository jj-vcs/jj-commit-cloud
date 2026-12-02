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

//! Tests for `scripts/check-git-import.sh`, the import check run after `jj cc import-git`.
//!
//! Each scenario imports a small fixture repository into a SQLite server and runs the script
//! against the original fixture: a correct import, one changed byte, a failed export, and bad
//! arguments.

#![cfg(unix)]

use std::ffi::OsStr;
use std::fs;
use std::os::unix::fs::PermissionsExt as _;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};

const GIT_IDENTITY: &[(&str, &str)] = &[
    ("GIT_AUTHOR_NAME", "Git Author"),
    ("GIT_AUTHOR_EMAIL", "author@example.com"),
    ("GIT_AUTHOR_DATE", "1730000000 +0000"),
    ("GIT_COMMITTER_NAME", "Git Committer"),
    ("GIT_COMMITTER_EMAIL", "committer@example.com"),
    ("GIT_COMMITTER_DATE", "1730000000 +0000"),
];

fn git(dir: &Path, args: &[&str]) -> String {
    let out = Command::new("git")
        .current_dir(dir)
        .args(args)
        .envs(GIT_IDENTITY.iter().copied())
        .output()
        .expect("git CLI should execute");
    assert!(
        out.status.success(),
        "git {args:?} failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8(out.stdout).unwrap().trim().to_string()
}

/// Builds `c1 -> c2 -> c3` on `main`, `f1` on `feature` from `c1`, and a merge into `main`.
/// `a_txt` is the content the root commit `c1` adds and `b_txt` the content `c2` adds, so two
/// fixtures can differ in exactly one file of one commit.
fn make_fixture(dir: &Path, a_txt: &str, b_txt: &str) {
    fs::create_dir_all(dir).unwrap();
    git(dir, &["init", "-b", "main"]);
    fs::write(dir.join("a.txt"), a_txt).unwrap();
    fs::write(dir.join("run.sh"), "#!/bin/sh\necho hi\n").unwrap();
    fs::set_permissions(dir.join("run.sh"), fs::Permissions::from_mode(0o755)).unwrap();
    std::os::unix::fs::symlink("a.txt", dir.join("link")).unwrap();
    git(dir, &["add", "."]);
    git(dir, &["commit", "-m", "c1"]);
    fs::write(dir.join("b.txt"), b_txt).unwrap();
    git(dir, &["add", "."]);
    git(dir, &["commit", "-m", "c2"]);
    fs::write(dir.join("a.txt"), "two\n").unwrap();
    git(dir, &["commit", "-am", "c3"]);
    git(dir, &["checkout", "-b", "feature", "HEAD~2"]);
    fs::write(dir.join("f.txt"), "f\n").unwrap();
    git(dir, &["add", "."]);
    git(dir, &["commit", "-m", "f1"]);
    git(dir, &["checkout", "main"]);
    git(dir, &["merge", "--no-ff", "feature", "-m", "merge"]);
}

struct Env {
    dir: tempfile::TempDir,
    server: testutils::ServerGuard,
}

impl Env {
    async fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        fs::create_dir_all(dir.path().join("xdg")).unwrap();
        fs::create_dir_all(dir.path().join("tmp")).unwrap();
        let server = testutils::spawn_sqlite_server(&dir.path().join("check.db")).await;
        Self { dir, server }
    }

    fn path(&self, name: &str) -> PathBuf {
        self.dir.path().join(name)
    }

    /// Sets the environment both jj and the script need: no daemon, an isolated config, and a
    /// private TMPDIR so the test can check that the script removes its temporary export.
    fn isolate(&self, cmd: &mut Command) {
        for var in testutils::SANITIZED_DAEMON_ENV_VARS {
            cmd.env_remove(var);
        }
        cmd.env_remove("JJ_CC_DAEMON_SOCKET_DIR")
            .env("XDG_CONFIG_HOME", self.path("xdg"))
            .env("JJ_CC_DAEMON_CONFIG", self.path("xdg/daemon.toml"))
            .env("JJ_CC_USE_DAEMON", "0")
            .env("JJ_USER", "Cloud Developer")
            .env("JJ_EMAIL", "dev@example.com")
            .env("TMPDIR", self.path("tmp"));
    }

    fn import(&self, repo_id: &str, source: &Path) {
        let mut cmd = Command::new(assert_cmd::cargo::cargo_bin!("jj"));
        self.isolate(&mut cmd);
        let out = cmd
            .current_dir(self.dir.path())
            .args(["cc", "import-git", "--server", self.server.url()])
            .args(["--project-id", "proj", "--repo-id", repo_id, "--create"])
            .arg("--git-dir")
            .arg(source)
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "import-git failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
    }

    fn check(&self, repo_id: &str, source: &Path) -> Output {
        self.run_script(&[
            "--server".as_ref(),
            self.server.url().as_ref(),
            "--repo-id".as_ref(),
            repo_id.as_ref(),
            "--source".as_ref(),
            source.as_os_str(),
        ])
    }

    fn run_script(&self, args: &[&OsStr]) -> Output {
        let script = Path::new(env!("CARGO_MANIFEST_DIR")).join("../scripts/check-git-import.sh");
        let mut cmd = Command::new("bash");
        self.isolate(&mut cmd);
        let out = cmd
            .arg(script)
            .arg("--jj")
            .arg(assert_cmd::cargo::cargo_bin!("jj"))
            .args(args)
            .output()
            .unwrap();
        let leftover: Vec<_> = fs::read_dir(self.path("tmp")).unwrap().collect();
        assert!(
            leftover.is_empty(),
            "script left temporary files: {leftover:?}"
        );
        out
    }
}

fn stdout(out: &Output) -> String {
    String::from_utf8_lossy(&out.stdout).into_owned()
}

fn stderr(out: &Output) -> String {
    String::from_utf8_lossy(&out.stderr).into_owned()
}

#[tokio::test]
async fn test_check_git_import_passes_on_a_correct_import() {
    let env = Env::new().await;
    let source = env.path("source");
    make_fixture(&source, "one\n", "hello\n");
    env.import("repo-ok", &source);

    let out = env.check("repo-ok", &source);

    assert_eq!(out.status.code(), Some(0), "stderr: {}", stderr(&out));
    assert!(stdout(&out).contains("OK: all 5 commits match the Git source."));
}

#[tokio::test]
async fn test_check_git_import_fails_on_a_changed_byte() {
    let env = Env::new().await;
    let source = env.path("source");
    let altered = env.path("altered");
    make_fixture(&source, "one\n", "hello\n");
    make_fixture(&altered, "one\n", "hellp\n");
    env.import("repo-altered", &altered);

    let out = env.check("repo-altered", &source);

    assert_eq!(out.status.code(), Some(1), "stderr: {}", stderr(&out));
    assert!(stderr(&out).contains("FAIL: the import does not match the Git source."));
}

#[tokio::test]
async fn test_check_git_import_rejects_a_source_that_is_not_a_git_repository() {
    let env = Env::new().await;

    let out = env.check("repo-ok", &env.path("nope"));

    assert_eq!(out.status.code(), Some(2), "stderr: {}", stderr(&out));
    assert!(stderr(&out).contains("--source is not a usable Git repository"));
}

#[tokio::test]
async fn test_check_git_import_fails_when_the_export_fails() {
    let env = Env::new().await;
    let source = env.path("source");
    make_fixture(&source, "one\n", "hello\n");

    let out = env.run_script(&[
        "--server".as_ref(),
        "http://127.0.0.1:1".as_ref(),
        "--repo-id".as_ref(),
        "repo-ok".as_ref(),
        "--source".as_ref(),
        source.as_os_str(),
    ]);

    assert_eq!(out.status.code(), Some(1), "stderr: {}", stderr(&out));
    assert!(stderr(&out).contains("FAIL: jj cc export-git failed"));
}

#[tokio::test]
async fn test_check_git_import_rejects_missing_arguments_and_unknown_refs() {
    let env = Env::new().await;
    let source = env.path("source");
    make_fixture(&source, "one\n", "hello\n");

    let no_repo_id = env.run_script(&[
        "--server".as_ref(),
        env.server.url().as_ref(),
        "--source".as_ref(),
        source.as_os_str(),
    ]);
    assert_eq!(no_repo_id.status.code(), Some(2));
    assert!(stderr(&no_repo_id).contains("--repo-id is required"));

    let bad_ref = env.run_script(&[
        "--server".as_ref(),
        env.server.url().as_ref(),
        "--repo-id".as_ref(),
        "repo-ok".as_ref(),
        "--source".as_ref(),
        source.as_os_str(),
        "--ref".as_ref(),
        "no-such-branch".as_ref(),
    ]);
    assert_eq!(bad_ref.status.code(), Some(2));
    assert!(stderr(&bad_ref).contains("--ref no-such-branch is not a commit"));
}
