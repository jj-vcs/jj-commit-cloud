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

use std::process::Stdio;
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::Command;

pub struct ServerGuard {
    child: tokio::process::Child,
    url: String,
    daemons: DaemonSandbox,
}

impl ServerGuard {
    pub fn url(&self) -> &str {
        &self.url
    }

    /// A `jj` command whose auto-started daemons live in this server's
    /// sandbox and stop with the server.
    pub fn jj_cmd(&self) -> assert_cmd::Command {
        self.daemons.jj_cmd()
    }

    /// Where this server's auto-started daemons put their sockets.
    pub fn daemon_socket_dir(&self) -> &std::path::Path {
        self.daemons.path()
    }
}

/// Must match `cc_lib::client::DAEMON_SOCKET_DIR_ENV`.
const DAEMON_SOCKET_DIR_ENV: &str = "JJ_CC_DAEMON_SOCKET_DIR";

/// Environment variables read by `jj-cc-daemon` (via clap `env` or defaults) that are stripped
/// from test commands so a developer's shell environment cannot alter sandboxed daemons.
pub const SANITIZED_DAEMON_ENV_VARS: &[&str] = &[
    "JJ_CC_DAEMON_DIR",
    "JJ_CC_DAEMON_SOCKET",
    "JJ_CC_DAEMON_LISTEN",
    "JJ_CC_CACHE_DIR",
    "JJ_CC_UPSTREAM",
    "JJ_CC_DAEMON_ALLOW_UPSTREAM",
    "JJ_CC_DAEMON_MEMORY_MB",
    "JJ_CC_DAEMON_MAX_DISK_CACHE_MB",
    "JJ_CC_DISABLE_DISK_CACHE",
    "JJ_CC_DAEMON_IDLE_SECS",
];

/// Confines the daemons that `jj` starts on its own to one test.
///
/// `cc-lib` starts a `jj-cc-daemon` when nothing listens on the daemon
/// socket, detaches it, and never stops it. By default the socket is in
/// `/tmp`, named after the server URL, so the daemon outlives the test and a
/// later test whose server reuses the port can reach it. Commands from
/// [`DaemonSandbox::jj_cmd`] put the socket in a fresh temporary directory
/// instead, and dropping the sandbox stops every daemon whose socket is in
/// it.
pub struct DaemonSandbox {
    dir: tempfile::TempDir,
}

impl DaemonSandbox {
    pub fn new() -> Self {
        DaemonSandbox {
            dir: tempfile::tempdir().expect("daemon socket directory should have been created"),
        }
    }

    pub fn path(&self) -> &std::path::Path {
        self.dir.path()
    }

    /// The `jj` binary, with auto-started daemons kept in this sandbox.
    pub fn jj_cmd(&self) -> assert_cmd::Command {
        let mut cmd = find_jj_cmd();
        for var in SANITIZED_DAEMON_ENV_VARS {
            cmd.env_remove(var);
        }
        cmd.env(DAEMON_SOCKET_DIR_ENV, self.dir.path());
        cmd.env("JJ_CC_CACHE_DIR", self.dir.path().join("cache"));
        cmd
    }
}

impl Default for DaemonSandbox {
    fn default() -> Self {
        Self::new()
    }
}

impl Drop for DaemonSandbox {
    fn drop(&mut self) {
        // The daemons were started by `jj`, not by this process, so there is
        // no child handle to kill. Each one has its socket path, and so this
        // unique directory, on its command line.
        let pattern = self.dir.path().to_string_lossy().into_owned();
        let _ = std::process::Command::new("pkill")
            .args(["-f", &pattern])
            .status();
        // Wait until they are gone, so the next test starts clean.
        for _ in 0..100 {
            let alive = std::process::Command::new("pgrep")
                .args(["-f", &pattern])
                .stdout(Stdio::null())
                .status()
                .is_ok_and(|s| s.success());
            if !alive {
                return;
            }
            std::thread::sleep(Duration::from_millis(20));
        }
    }
}

impl Drop for ServerGuard {
    fn drop(&mut self) {
        let _ = self.child.start_kill();
    }
}

fn extract_listening_address(line: &str) -> Option<String> {
    let marker = "listening on ";
    if let Some(idx) = line.find(marker) {
        let addr_part = &line[idx + marker.len()..];
        let addr = addr_part.trim().to_string();
        if !addr.is_empty() {
            return Some(addr);
        }
    }
    None
}

pub async fn spawn_server() -> ServerGuard {
    spawn_server_with_args(&[]).await
}

pub fn server_binary_path() -> std::path::PathBuf {
    find_server_bin()
}

pub fn find_server_bin() -> std::path::PathBuf {
    if let Some(path) = option_env!("JJ_CC_SERVER_BIN") {
        return std::path::PathBuf::from(path);
    }
    let current_exe =
        std::env::current_exe().expect("The current test executable path should be retrievable");
    let target_dir = current_exe
        .parent()
        .expect("The deps directory should exist")
        .parent()
        .expect("The target profile directory should exist");
    let direct = target_dir.join(format!("jj-cc-server{}", std::env::consts::EXE_SUFFIX));
    if direct.exists() {
        return direct;
    }
    direct
}

fn find_jj_cmd() -> assert_cmd::Command {
    if let Ok(path) = std::env::var("CARGO_BIN_EXE_jj") {
        return assert_cmd::Command::new(path);
    }
    let current_exe = std::env::current_exe().unwrap();
    let target_dir = current_exe.parent().unwrap().parent().unwrap();
    let direct = target_dir.join(format!("jj{}", std::env::consts::EXE_SUFFIX));
    if direct.exists() {
        return assert_cmd::Command::new(direct);
    }
    assert_cmd::Command::cargo_bin("jj").expect("The jj CLI binary should have compiled")
}

pub const SANITIZED_SERVER_ENV_VARS: &[&str] = &[
    "JJ_CC_SERVER_AUTH_TOKEN",
    "JJ_CC_SERVER_AUTH_TOKEN_FILE",
    "JJ_CC_ALLOW_UNAUTHENTICATED",
];

pub async fn spawn_server_with_args(extra_args: &[&str]) -> ServerGuard {
    spawn_server_with_env(&[], extra_args).await
}

pub async fn spawn_server_with_env(env_vars: &[(&str, &str)], extra_args: &[&str]) -> ServerGuard {
    let server_binary_path = find_server_bin();

    let mut cmd = Command::new(server_binary_path);
    cmd.arg("--port=0");
    for var in SANITIZED_SERVER_ENV_VARS {
        cmd.env_remove(var);
    }
    for (k, v) in env_vars {
        cmd.env(k, v);
    }
    for arg in extra_args {
        cmd.arg(arg);
    }

    let mut child = cmd
        .kill_on_drop(true)
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .expect("The jj-cc-server process should have spawned");

    let stdout = child
        .stdout
        .take()
        .expect("The stdout pipe should have been captured from the child process");

    let mut reader = BufReader::new(stdout).lines();

    let timeout = tokio::time::sleep(Duration::from_secs(10));
    tokio::pin!(timeout);

    let server_addr = loop {
        tokio::select! {
            line_result = reader.next_line() => {
                match line_result {
                    Ok(Some(line)) => {
                        if let Some(addr) = extract_listening_address(&line) {
                            break addr;
                        }
                    }
                    Ok(None) => panic!("The stdout pipe should not have closed before the server listening address was printed"),
                    Err(e) => panic!("A line from the server stdout should have been read successfully: {:?}", e),
                }
            }
            _ = &mut timeout => {
                panic!("The server listening address should have appeared in stdout before timeout");
            }
        }
    };

    // Keep draining stdout in the background so the child process never blocks on a full pipe.
    tokio::spawn(async move { while let Ok(Some(_)) = reader.next_line().await {} });

    let url = format!("http://{}", server_addr);

    ServerGuard {
        child,
        url,
        daemons: DaemonSandbox::new(),
    }
}

pub async fn spawn_sqlite_server(db_path: &std::path::Path) -> ServerGuard {
    let sqlite_arg = format!("--sqlite-path={}", db_path.display());
    spawn_server_with_args(&["--store-type=sqlite", &sqlite_arg]).await
}

/// Struct to hold the jj-cc-server instance and the temporary test directory where changes are made to the working directory for cli integration tests
pub struct TestWorkspace {
    server: ServerGuard,
    temp_dir: tempfile::TempDir,
    _db_dir: Option<tempfile::TempDir>,
    db_path: Option<std::path::PathBuf>,
}

impl TestWorkspace {
    /// Spawns a new dynamic-port `jj-cc-server` instance and initializes a temporary
    /// Commit Cloud repository workspace using `jj cc init`.
    pub async fn init() -> Self {
        let server = spawn_server().await;
        let temp_dir =
            tempfile::tempdir().expect("temporary directory should have been created for testing");
        let repo_path = temp_dir.path();

        let mut init_cmd = server.jj_cmd();

        init_cmd
            .current_dir(repo_path)
            .env("JJ_USER", "Test User")
            .env("JJ_EMAIL", "test.user@example.com")
            .args([
                "cc",
                "init",
                "--server",
                server.url(),
                "--project-id",
                "test-project",
                "--create",
                ".",
            ]);

        init_cmd.assert().success();

        TestWorkspace {
            server,
            temp_dir,
            _db_dir: None,
            db_path: None,
        }
    }

    pub async fn init_sqlite() -> Self {
        let db_dir = tempfile::tempdir()
            .expect("temporary directory should have been created for sqlite db");
        let db_path = db_dir.path().join("commit_cloud.db");
        let server = spawn_sqlite_server(&db_path).await;
        let temp_dir =
            tempfile::tempdir().expect("temporary directory should have been created for testing");
        let repo_path = temp_dir.path();

        let mut init_cmd = server.jj_cmd();

        init_cmd
            .current_dir(repo_path)
            .env("JJ_USER", "Test User")
            .env("JJ_EMAIL", "test.user@example.com")
            .args([
                "cc",
                "init",
                "--server",
                server.url(),
                "--project-id",
                "test-project",
                "--create",
                ".",
            ]);

        init_cmd.assert().success();

        TestWorkspace {
            server,
            temp_dir,
            _db_dir: Some(db_dir),
            db_path: Some(db_path),
        }
    }

    pub fn db_path(&self) -> &std::path::Path {
        self.db_path
            .as_deref()
            .expect("db_path should only be called on workspaces initialized with SQLite")
    }

    pub fn repo_path(&self) -> &std::path::Path {
        self.temp_dir.path()
    }

    pub fn server_url(&self) -> &str {
        self.server.url()
    }

    /// The workspace's server; its `jj_cmd` runs `jj` outside the workspace
    /// directory with the same daemon sandbox.
    pub fn server(&self) -> &ServerGuard {
        &self.server
    }

    pub fn jj_cmd(&self) -> assert_cmd::Command {
        let mut cmd = self.server.jj_cmd();
        cmd.current_dir(self.repo_path());
        cmd.env("JJ_USER", "Test User");
        cmd.env("JJ_EMAIL", "test.user@example.com");
        cmd
    }

    pub async fn mount_vfs(&self) -> VfsMountGuard {
        spawn_vfs_mount(self.repo_path()).await
    }
}

pub struct VfsMountGuard {
    child: Option<tokio::process::Child>,
    mount_dir: tempfile::TempDir,
}

impl VfsMountGuard {
    pub fn mountpoint(&self) -> &std::path::Path {
        self.mount_dir.path()
    }
}

impl Drop for VfsMountGuard {
    fn drop(&mut self) {
        if let Some(mut child) = self.child.take() {
            let _ = child.start_kill();
        }
        #[cfg(target_os = "linux")]
        {
            let _ = std::process::Command::new("fusermount")
                .arg("-u")
                .arg(self.mount_dir.path())
                .status();
        }
    }
}

/// Locates the `jjfsd` FUSE daemon, which is built from the separate jj-vfs
/// repository and is not part of this workspace.
fn find_jjfsd_bin() -> std::path::PathBuf {
    if let Some(path) = std::env::var_os("JJFSD_BIN") {
        return std::path::PathBuf::from(path);
    }
    let exe_name = format!("jjfsd{}", std::env::consts::EXE_SUFFIX);
    if let Some(path_var) = std::env::var_os("PATH") {
        for dir in std::env::split_paths(&path_var) {
            let candidate = dir.join(&exe_name);
            if candidate.is_file() {
                return candidate;
            }
        }
    }
    let current_exe = std::env::current_exe().unwrap_or_default();
    let target_dir = current_exe
        .parent()
        .unwrap_or(std::path::Path::new(""))
        .parent()
        .unwrap_or(std::path::Path::new(""));
    target_dir.join(exe_name)
}

pub async fn spawn_vfs_mount(workspace_path: &std::path::Path) -> VfsMountGuard {
    let mount_dir = tempfile::tempdir().expect("Failed to create tempdir for vfs mount");
    let vfs_bin = find_jjfsd_bin();
    let mut cmd = tokio::process::Command::new(vfs_bin);
    cmd.arg(mount_dir.path());
    cmd.arg(workspace_path);
    cmd.env("JJ_USER", "Test User");
    cmd.env("JJ_EMAIL", "test.user@example.com");
    let mut child = cmd.spawn().expect("Failed to spawn jjfsd");

    let commits_dir = mount_dir.path().join("commits");
    let mut ready = false;
    for _ in 0..50 {
        if commits_dir.exists() {
            ready = true;
            break;
        }
        if let Ok(Some(status)) = child.try_wait() {
            panic!("jjfsd exited prematurely with status: {:?}", status);
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(ready, "VFS mount point did not become ready in time");

    VfsMountGuard {
        child: Some(child),
        mount_dir,
    }
}

fn find_daemon_bin() -> std::path::PathBuf {
    if let Some(path) = option_env!("JJ_CC_DAEMON_BIN") {
        return std::path::PathBuf::from(path);
    }
    let current_exe =
        std::env::current_exe().expect("The current test executable path should be retrievable");
    let target_dir = current_exe
        .parent()
        .expect("The deps directory should exist")
        .parent()
        .expect("The target profile directory should exist");
    let direct = target_dir.join(format!("jj-cc-daemon{}", std::env::consts::EXE_SUFFIX));
    if direct.exists() {
        return direct;
    }
    direct
}

pub struct DaemonGuard {
    child: Option<tokio::process::Child>,
    socket_path: std::path::PathBuf,
    _temp_dir: tempfile::TempDir,
}

impl DaemonGuard {
    pub fn socket_path(&self) -> &std::path::Path {
        &self.socket_path
    }
}

impl Drop for DaemonGuard {
    fn drop(&mut self) {
        if let Some(mut child) = self.child.take() {
            let _ = child.start_kill();
        }
        if self.socket_path.exists() {
            let _ = std::fs::remove_file(&self.socket_path);
        }
    }
}

pub async fn spawn_daemon(server_url: &str) -> DaemonGuard {
    let temp_dir = tempfile::tempdir().expect("Failed to create tempdir for daemon socket");
    let socket_path = temp_dir.path().join("daemon.sock");
    let cache_dir = temp_dir.path().join("cache");
    let daemon_bin = find_daemon_bin();
    let mut cmd = tokio::process::Command::new(daemon_bin);
    for var in SANITIZED_DAEMON_ENV_VARS {
        cmd.env_remove(var);
    }
    cmd.arg("--server").arg(server_url);
    cmd.arg("--socket").arg(&socket_path);
    cmd.arg("--cache-dir").arg(&cache_dir);
    let child = cmd.spawn().expect("Failed to spawn jj-cc-daemon");

    let mut ready = false;
    for _ in 0..100 {
        if socket_path.exists() {
            ready = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(ready, "Daemon socket did not become ready in time");

    DaemonGuard {
        child: Some(child),
        socket_path,
        _temp_dir: temp_dir,
    }
}
