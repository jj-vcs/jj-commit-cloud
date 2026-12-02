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

//! Local workspace state persistence under `.jj-server-thin/state.json`.
//!
//! # Authority and Crash-Safety Ordering
//! `state.json` is a non-authoritative local cache of the last server-acknowledged workspace
//! metadata (`wc_commit_id`, `tree_id`, `operation_id`) and file stat fingerprints. Updates are
//! written to a sibling temporary file with `0600` permissions inside a non-symlink `0700`
//! directory and published by atomic rename so crashes never leave truncated JSON. Raw tokens
//! are never stored.
//!
//! # Concurrency and Merge Invariants
//! Workspace discovery walks parent directories looking for `.jj-server-thin/state.json`. The
//! state directory is distinct from `.jj/` so `jj-server-thin` never collides with or impersonates
//! a full `jj` checkout.

use std::collections::BTreeMap;
use std::fs;
use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use anyhow::{Context, Result, bail};
use serde::{Deserialize, Serialize};

static TMP_FILE_COUNTER: AtomicU64 = AtomicU64::new(0);

fn default_true() -> bool {
    true
}

/// Directory name inside a workspace root holding `jj-server-thin` metadata.
pub const STATE_DIR_NAME: &str = ".jj-server-thin";
/// File name inside [`STATE_DIR_NAME`] storing serialized [`WorkspaceState`].
pub const STATE_FILE_NAME: &str = "state.json";
/// Current schema version for [`WorkspaceState`].
pub const STATE_VERSION: u32 = 1;

/// Tracked entry kind in the local stat cache.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CachedKind {
    File,
    Executable,
    Symlink,
}

/// Stat fingerprint and content digest of a workspace path last synced with the server.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CachedFile {
    pub kind: CachedKind,
    pub len: u64,
    pub mtime_sec: i64,
    pub mtime_nsec: u32,
    #[serde(default)]
    pub ino: u64,
    #[serde(default)]
    pub dev: u64,
    /// Lowercase hex SHA-256 of file content (or symlink target bytes), used to resolve
    /// coarse-mtime racy modifications without false negatives.
    #[serde(default)]
    pub sha256: String,
}

/// Persisted thin-workspace state on disk (never holds credentials).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkspaceState {
    pub version: u32,
    pub server_url: String,
    pub project_id: String,
    pub repo_id: String,
    pub workspace_name: String,
    pub workspace_id: String,
    pub wc_commit_id: String,
    pub wc_change_id: String,
    pub tree_id: String,
    pub operation_id: String,
    /// Whether the working-copy tree for `wc_commit_id` has been materialized on disk.
    /// Kept separate from `tree_id` because `tree_id` may be empty on conflicted `@` or after a
    /// dirty `Query` that does not return a resolved tree ID.
    #[serde(default = "default_true")]
    pub materialized: bool,
    /// Wall-clock UNIX timestamp (nanoseconds) when the last scan started, used to detect
    /// racy same-tick edits.
    #[serde(default)]
    pub last_scan_ns: i128,
    #[serde(default)]
    pub files: BTreeMap<String, CachedFile>,
    /// Commit hex ID currently materialized on disk by `checkout --read-only`, when detached
    /// from `@`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detached_commit_id: Option<String>,
    /// Root tree hex ID currently materialized on disk by `checkout --read-only`, when detached
    /// from `@`.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub detached_tree_id: String,
    /// Stat-cache map for the detached read-only tree on disk (empty when attached to `@`).
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub detached_files: BTreeMap<String, CachedFile>,
}

impl WorkspaceState {
    /// Returns `true` when disk currently holds a read-only checkout detached from `@`.
    pub fn is_detached(&self) -> bool {
        self.detached_commit_id.is_some()
    }

    /// Returns the path to `.jj-server-thin/state.json` under `workspace_root`.
    pub fn state_file_path(workspace_root: &Path) -> PathBuf {
        workspace_root.join(STATE_DIR_NAME).join(STATE_FILE_NAME)
    }

    fn parse(raw: &str, path: &Path) -> Result<Self> {
        let state: Self = serde_json::from_str(raw)
            .with_context(|| format!("failed to parse workspace state {}", path.display()))?;
        if state.version != STATE_VERSION {
            bail!(
                "unsupported workspace state version {} in {} (expected {STATE_VERSION})",
                state.version,
                path.display()
            );
        }
        Ok(state)
    }

    /// Loads workspace state from `workspace_root/.jj-server-thin/state.json`.
    pub fn load(workspace_root: &Path) -> Result<Self> {
        let state_dir = workspace_root.join(STATE_DIR_NAME);
        reject_symlink(&state_dir)?;
        let path = state_dir.join(STATE_FILE_NAME);
        reject_symlink(&path)?;
        let raw = fs::read_to_string(&path)
            .with_context(|| format!("failed to read workspace state {}", path.display()))?;
        Self::parse(&raw, &path)
    }

    /// Loads workspace state if `.jj-server-thin/state.json` exists, returning `Ok(None)` only when
    /// the state directory or file does not exist. Symlinks, non-directory `.jj-server-thin` paths,
    /// permission errors, corrupt JSON, and unsupported schema versions are propagated as errors.
    pub fn load_optional(workspace_root: &Path) -> Result<Option<Self>> {
        let state_dir = workspace_root.join(STATE_DIR_NAME);
        match fs::symlink_metadata(&state_dir) {
            Ok(meta) if meta.file_type().is_symlink() => {
                bail!("refusing to follow symlink at {}", state_dir.display());
            }
            Ok(meta) if !meta.file_type().is_dir() => {
                bail!(
                    "state path {} exists and is not a directory",
                    state_dir.display()
                );
            }
            Ok(_) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(e) => {
                return Err(e).with_context(|| format!("failed to stat {}", state_dir.display()));
            }
        }
        let path = state_dir.join(STATE_FILE_NAME);
        reject_symlink(&path)?;
        let raw = match fs::read_to_string(&path) {
            Ok(raw) => raw,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(e) => {
                return Err(e)
                    .with_context(|| format!("failed to read workspace state {}", path.display()));
            }
        };
        Self::parse(&raw, &path).map(Some)
    }

    /// Walks upward from `start_dir` to find the nearest ancestor containing
    /// `.jj-server-thin/state.json`.
    pub fn discover(start_dir: &Path) -> Result<(PathBuf, Self)> {
        let abs = if start_dir.is_absolute() {
            start_dir.to_path_buf()
        } else {
            std::env::current_dir()
                .context("failed to resolve current directory")?
                .join(start_dir)
        };
        for ancestor in abs.ancestors() {
            if let Some(state) = Self::load_optional(ancestor)? {
                return Ok((ancestor.to_path_buf(), state));
            }
        }
        bail!(
            "no thin workspace found in {} or any parent directory (run `jj-server-thin open` first)",
            abs.display()
        )
    }

    /// Persists workspace state atomically with owner-only permissions (`0700` dir, `0600` file
    /// on Unix).
    pub fn save(&self, workspace_root: &Path) -> Result<()> {
        let state_dir = workspace_root.join(STATE_DIR_NAME);
        ensure_private_dir(&state_dir)?;

        let final_path = state_dir.join(STATE_FILE_NAME);
        reject_symlink(&final_path)?;

        let seq = TMP_FILE_COUNTER.fetch_add(1, Ordering::Relaxed);
        let tmp_name = format!(
            ".{STATE_FILE_NAME}.tmp.{}.{}.{seq}",
            std::process::id(),
            current_unix_ns()
        );
        let tmp_path = state_dir.join(tmp_name);

        let payload = serde_json::to_vec_pretty(self).context("failed to serialize state")?;

        let write_result = (|| -> Result<()> {
            let mut file = create_private_file(&tmp_path)?;
            file.write_all(&payload)
                .with_context(|| format!("failed to write {}", tmp_path.display()))?;
            file.sync_all()
                .with_context(|| format!("failed to sync {}", tmp_path.display()))?;
            drop(file);
            fs::rename(&tmp_path, &final_path).with_context(|| {
                format!(
                    "failed to publish state {} -> {}",
                    tmp_path.display(),
                    final_path.display()
                )
            })?;
            Ok(())
        })();

        if write_result.is_err() {
            let _ = fs::remove_file(&tmp_path);
        }
        write_result
    }

    /// Removes `.jj-server-thin/state.json` and the `.jj-server-thin` directory if empty.
    pub fn remove(workspace_root: &Path) -> Result<()> {
        let state_dir = workspace_root.join(STATE_DIR_NAME);
        reject_symlink(&state_dir)?;
        let path = state_dir.join(STATE_FILE_NAME);
        reject_symlink(&path)?;
        match fs::remove_file(&path) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => {
                return Err(e).with_context(|| format!("failed to remove {}", path.display()));
            }
        }
        let _ = fs::remove_dir(&state_dir);
        Ok(())
    }
}

/// Returns current UNIX epoch time in nanoseconds (or 0 if the system clock precedes 1970).
pub fn current_unix_ns() -> i128 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos() as i128)
        .unwrap_or(0)
}

fn reject_symlink(path: &Path) -> Result<()> {
    match fs::symlink_metadata(path) {
        Ok(meta) if meta.file_type().is_symlink() => {
            bail!("refusing to follow symlink at {}", path.display());
        }
        Ok(_) => Ok(()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(e).with_context(|| format!("failed to stat {}", path.display())),
    }
}

fn ensure_private_dir(dir: &Path) -> Result<()> {
    match fs::symlink_metadata(dir) {
        Ok(meta) if meta.file_type().is_symlink() => {
            bail!("refusing to follow symlink at {}", dir.display());
        }
        Ok(meta) if !meta.file_type().is_dir() => {
            bail!("state path {} exists and is not a directory", dir.display());
        }
        Ok(_) => {}
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            #[cfg(unix)]
            {
                use std::os::unix::fs::DirBuilderExt as _;
                fs::DirBuilder::new()
                    .recursive(true)
                    .mode(0o700)
                    .create(dir)
                    .with_context(|| {
                        format!("failed to create state directory {}", dir.display())
                    })?;
            }
            #[cfg(not(unix))]
            {
                fs::create_dir_all(dir).with_context(|| {
                    format!("failed to create state directory {}", dir.display())
                })?;
            }
        }
        Err(e) => return Err(e).with_context(|| format!("failed to stat {}", dir.display())),
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        fs::set_permissions(dir, fs::Permissions::from_mode(0o700)).with_context(|| {
            format!(
                "failed to set 0700 permissions on state directory {}",
                dir.display()
            )
        })?;
    }
    Ok(())
}

fn create_private_file(path: &Path) -> Result<fs::File> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::{OpenOptionsExt as _, PermissionsExt as _};
        let file = fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(path)
            .with_context(|| format!("failed to create temp state file {}", path.display()))?;
        // Explicit fchmod on the open handle makes permissions independent of process umask.
        file.set_permissions(fs::Permissions::from_mode(0o600))
            .with_context(|| format!("failed to chmod 0600 {}", path.display()))?;
        Ok(file)
    }
    #[cfg(not(unix))]
    {
        fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(path)
            .with_context(|| format!("failed to create temp state file {}", path.display()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_state() -> WorkspaceState {
        WorkspaceState {
            version: STATE_VERSION,
            server_url: "http://127.0.0.1:8080".to_string(),
            project_id: "demo".to_string(),
            repo_id: "demo-actor-1".to_string(),
            workspace_name: "default".to_string(),
            workspace_id: "demo-actor-1/default".to_string(),
            wc_commit_id: "a".repeat(40),
            wc_change_id: "z".repeat(32),
            tree_id: jj_server_common::EMPTY_TREE_ID_HEX.to_string(),
            operation_id: "b".repeat(32),
            materialized: true,
            last_scan_ns: 0,
            files: BTreeMap::new(),
            detached_commit_id: None,
            detached_tree_id: String::new(),
            detached_files: BTreeMap::new(),
        }
    }

    #[test]
    fn round_trip_save_load_and_discover() {
        let dir = tempfile::tempdir().unwrap();
        let nested = dir.path().join("a/b/c");
        fs::create_dir_all(&nested).unwrap();

        let state = sample_state();
        state.save(dir.path()).unwrap();

        let loaded = WorkspaceState::load(dir.path()).unwrap();
        assert_eq!(loaded, state);

        let (root, discovered) = WorkspaceState::discover(&nested).unwrap();
        assert_eq!(root, dir.path());
        assert_eq!(discovered, state);

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            let dir_mode = fs::metadata(dir.path().join(STATE_DIR_NAME))
                .unwrap()
                .permissions()
                .mode()
                & 0o777;
            let file_mode = fs::metadata(WorkspaceState::state_file_path(dir.path()))
                .unwrap()
                .permissions()
                .mode()
                & 0o777;
            assert_eq!(dir_mode, 0o700);
            assert_eq!(file_mode, 0o600);
        }
    }

    #[cfg(unix)]
    #[test]
    fn rejects_symlinked_state_dir() {
        let dir = tempfile::tempdir().unwrap();
        let target = tempfile::tempdir().unwrap();
        std::os::unix::fs::symlink(target.path(), dir.path().join(STATE_DIR_NAME)).unwrap();

        let err = sample_state().save(dir.path()).unwrap_err();
        assert!(err.to_string().contains("symlink"));
    }

    #[cfg(unix)]
    #[test]
    fn remove_rejects_dangling_state_file_symlink() {
        let dir = tempfile::tempdir().unwrap();
        fs::create_dir_all(dir.path().join(STATE_DIR_NAME)).unwrap();
        std::os::unix::fs::symlink(
            dir.path().join("does-not-exist"),
            WorkspaceState::state_file_path(dir.path()),
        )
        .unwrap();

        let err = WorkspaceState::remove(dir.path()).unwrap_err();
        assert!(err.to_string().contains("symlink"));
    }

    #[test]
    fn load_optional_distinguishes_missing_from_corrupt_and_unsupported() {
        let dir = tempfile::tempdir().unwrap();
        assert_eq!(WorkspaceState::load_optional(dir.path()).unwrap(), None);

        let state_dir = dir.path().join(STATE_DIR_NAME);
        fs::create_dir_all(&state_dir).unwrap();
        assert_eq!(WorkspaceState::load_optional(dir.path()).unwrap(), None);

        let path = WorkspaceState::state_file_path(dir.path());
        fs::write(&path, "{not valid json").unwrap();
        assert!(WorkspaceState::load_optional(dir.path()).is_err());

        let mut bad_ver = sample_state();
        bad_ver.version = STATE_VERSION + 1;
        fs::write(&path, serde_json::to_vec(&bad_ver).unwrap()).unwrap();
        let err = WorkspaceState::load_optional(dir.path()).unwrap_err();
        assert!(
            err.to_string()
                .contains("unsupported workspace state version")
        );

        // Older state files omitting `materialized` default it to `true`.
        let mut legacy: serde_json::Value = serde_json::to_value(sample_state()).unwrap();
        legacy.as_object_mut().unwrap().remove("materialized");
        fs::write(&path, serde_json::to_vec(&legacy).unwrap()).unwrap();
        let loaded = WorkspaceState::load_optional(dir.path()).unwrap().unwrap();
        assert!(loaded.materialized);
    }

    #[test]
    fn load_optional_rejects_non_dir_state_path() {
        let dir = tempfile::tempdir().unwrap();
        fs::write(dir.path().join(STATE_DIR_NAME), b"not a dir").unwrap();
        let err = WorkspaceState::load_optional(dir.path()).unwrap_err();
        assert!(err.to_string().contains("not a directory"));
    }

    #[test]
    fn discover_fails_closed_on_broken_nested_state_instead_of_ascending() {
        let parent = tempfile::tempdir().unwrap();
        sample_state().save(parent.path()).unwrap();

        // Non-directory `.jj-server-thin` in a child must fail closed rather than picking up parent.
        let child_file = parent.path().join("child-file");
        fs::create_dir_all(&child_file).unwrap();
        fs::write(child_file.join(STATE_DIR_NAME), b"not a dir").unwrap();
        let err = WorkspaceState::discover(&child_file).unwrap_err();
        assert!(err.to_string().contains("not a directory"));

        // Corrupt `.jj-server-thin/state.json` in a child must also fail closed.
        let child_corrupt = parent.path().join("child-corrupt");
        fs::create_dir_all(child_corrupt.join(STATE_DIR_NAME)).unwrap();
        fs::write(WorkspaceState::state_file_path(&child_corrupt), "{bad").unwrap();
        assert!(WorkspaceState::discover(&child_corrupt).is_err());

        #[cfg(unix)]
        {
            let child_symlink = parent.path().join("child-symlink");
            fs::create_dir_all(&child_symlink).unwrap();
            std::os::unix::fs::symlink(
                parent.path().join("missing-target"),
                child_symlink.join(STATE_DIR_NAME),
            )
            .unwrap();
            let err = WorkspaceState::discover(&child_symlink).unwrap_err();
            assert!(err.to_string().contains("symlink"));
        }
    }
}
