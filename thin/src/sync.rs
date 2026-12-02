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

//! Local workspace stat-cache scanner and server-diff materializer for `jj-server-thin`.
//!
//! # Authority and Crash-Safety Ordering
//! Every path returned by the server (`CheckoutResponse.changes` or
//! `RunActionsResponse.working_copy_changes`) is validated before any filesystem mutation
//! occurs, rejecting traversal segments, leading slashes, NUL bytes, and reserved control
//! directories (`.jj-server-thin`, `.jj`, `.git`). Deletes are applied deepest-first before
//! writes, and the updated stat map is persisted only after materialization finishes.
//!
//! # Concurrency and Merge Invariants
//! Dirty detection compares `lstat` fingerprints (`kind`, `len`, `mtime`, `ino`, `dev`) against
//! the cached map and re-hashes files whose `mtime` falls within a 50 ms racy-mtime window of
//! the previous scan so rapid same-length overwrites are never missed.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Component, Path, PathBuf};

use anyhow::{Context, Result, bail};
use jj_server_common::v1::{ChangeEntry, ChangeKind};
use sha2::{Digest as _, Sha256};
use walkdir::WalkDir;

use crate::state::{CachedFile, CachedKind, STATE_DIR_NAME, WorkspaceState, current_unix_ns};

/// Top-level or nested directory names ignored during workspace scans and rejected on
/// server-driven materialization.
pub const IGNORED_DIRS: &[&str] = &[STATE_DIR_NAME, ".jj", ".git"];

/// Window (in nanoseconds) around `last_scan_ns` in which matching `lstat` stamps trigger a
/// SHA-256 content check to defeat coarse filesystem timestamp granularity (racy-mtime).
const RACY_MTIME_WINDOW_NS: i128 = 50_000_000;
/// Wider racy-mtime window (1 second) when a filesystem reports zero sub-second mtime
/// granularity (`mtime_nsec == 0`).
const COARSE_RACY_MTIME_WINDOW_NS: i128 = 1_000_000_000;

/// Result of scanning the local workspace directory against the cached stat map.
#[derive(Debug, Clone)]
pub struct ScanResult {
    /// Dirty path mutations ready to send in `inline_changes`.
    pub changes: Vec<ChangeEntry>,
    /// Next stat-cache map to persist once `changes` are acknowledged by the server.
    pub next_files: BTreeMap<String, CachedFile>,
    /// Wall-clock UNIX timestamp (nanoseconds) captured at the start of the scan.
    pub scan_start_ns: i128,
}

fn is_ignored_dir(segment: &str) -> bool {
    IGNORED_DIRS
        .iter()
        .any(|ignored| segment.eq_ignore_ascii_case(ignored))
}

/// Validates a repository-relative workspace path and rejects reserved control directories.
pub fn validate_workspace_rel_path(path: &str) -> Result<()> {
    if path.is_empty() {
        bail!("workspace path must not be empty");
    }
    jj_server_common::validate_optional_repo_path(path)
        .map_err(|msg| anyhow::anyhow!("invalid workspace path {path:?}: {msg}"))?;
    for segment in path.split('/') {
        if is_ignored_dir(segment) {
            bail!("workspace path {path:?} touches reserved directory {segment:?}");
        }
        #[cfg(windows)]
        {
            let mut comps = Path::new(segment).components();
            match (comps.next(), comps.next()) {
                (Some(Component::Normal(_)), None) if !segment.contains('\\') => {}
                _ => bail!("workspace path {path:?} contains invalid Windows path segment"),
            }
        }
    }
    Ok(())
}

/// Validates a server-returned [`ChangeEntry`] before materializing it or updating the stat cache.
pub fn validate_server_change_entry(change: &ChangeEntry) -> Result<ChangeKind> {
    validate_workspace_rel_path(&change.path)?;
    let kind = ChangeKind::try_from(change.kind).unwrap_or(ChangeKind::Unspecified);
    match kind {
        ChangeKind::Unspecified => {
            bail!(
                "server returned unspecified ChangeKind for {:?}",
                change.path
            );
        }
        ChangeKind::File | ChangeKind::Executable => {
            if !change.file_id.is_empty() {
                bail!(
                    "server returned unsupported file_id reference for {:?} \
                     (expected inline content)",
                    change.path
                );
            }
        }
        ChangeKind::Symlink if change.symlink_target.is_empty() => {
            bail!("server returned empty symlink target for {:?}", change.path);
        }
        ChangeKind::Symlink if change.symlink_target.contains('\0') => {
            bail!(
                "server returned symlink target containing NUL byte for {:?}",
                change.path
            );
        }
        ChangeKind::Symlink | ChangeKind::Delete => {}
    }
    Ok(kind)
}

/// Validates every server-returned [`ChangeEntry`] before mutating local state or disk.
pub fn validate_server_changes(changes: &[ChangeEntry]) -> Result<()> {
    for change in changes {
        validate_server_change_entry(change)?;
    }
    Ok(())
}

/// Computes lowercase hex SHA-256 of raw bytes.
pub fn sha256_hex(bytes: &[u8]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(bytes);
    hex::encode(hasher.finalize())
}

/// Scans `workspace_root` against `state.files` and returns the dirty [`ChangeEntry`] set.
pub fn scan_workspace(workspace_root: &Path, state: &WorkspaceState) -> Result<ScanResult> {
    scan_files(workspace_root, &state.files, state.last_scan_ns)
}

/// Scans `workspace_root` against an explicit cached file map and previous scan timestamp.
pub fn scan_files(
    workspace_root: &Path,
    files: &BTreeMap<String, CachedFile>,
    last_scan_ns: i128,
) -> Result<ScanResult> {
    let scan_start_ns = current_unix_ns();
    let mut next_files = BTreeMap::new();
    let mut seen_paths = BTreeSet::new();
    let mut changes = Vec::new();

    let walker = WalkDir::new(workspace_root)
        .follow_links(false)
        .into_iter()
        .filter_entry(|entry| {
            if entry.depth() == 0 {
                return true;
            }
            let name = entry.file_name().to_str();
            !matches!(name, Some(n) if is_ignored_dir(n))
        });

    for entry_res in walker {
        let entry = entry_res
            .with_context(|| format!("failed to walk workspace {}", workspace_root.display()))?;
        if entry.depth() == 0 {
            continue;
        }
        let ft = entry.file_type();
        if ft.is_dir() {
            continue;
        }
        if !ft.is_file() && !ft.is_symlink() {
            continue;
        }

        let abs_path = entry.path();
        let rel = abs_path
            .strip_prefix(workspace_root)
            .with_context(|| format!("failed to relativize {}", abs_path.display()))?;
        let rel_str = path_to_repo_string(rel)?;
        validate_workspace_rel_path(&rel_str)?;

        let meta = fs::symlink_metadata(abs_path)
            .with_context(|| format!("failed to lstat {}", abs_path.display()))?;
        #[allow(unused_mut)]
        let mut stamp = stat_from_metadata(&meta);
        let prev = files.get(&rel_str);
        #[cfg(not(unix))]
        {
            stamp.kind = resolve_non_unix_kind(stamp.kind, prev.map(|p| p.kind));
        }
        seen_paths.insert(rel_str.clone());

        let file_mtime_ns = (stamp.mtime_sec as i128) * 1_000_000_000 + (stamp.mtime_nsec as i128);
        let racy_window = if stamp.mtime_nsec == 0 {
            COARSE_RACY_MTIME_WINDOW_NS
        } else {
            RACY_MTIME_WINDOW_NS
        };
        let in_racy_window =
            last_scan_ns <= 0 || file_mtime_ns >= last_scan_ns.saturating_sub(racy_window);

        if let Some(prev) = prev
            && prev.kind == stamp.kind
            && prev.len == stamp.len
            && prev.mtime_sec == stamp.mtime_sec
            && prev.mtime_nsec == stamp.mtime_nsec
            && prev.ino == stamp.ino
            && prev.dev == stamp.dev
        {
            if !in_racy_window {
                next_files.insert(rel_str, prev.clone());
                continue;
            }
            let (entry_proto, content_sha) = read_change_entry(&rel_str, abs_path, stamp.kind)?;
            if !prev.sha256.is_empty() && prev.sha256 == content_sha {
                next_files.insert(rel_str, prev.clone());
                continue;
            }
            next_files.insert(rel_str, stamp.into_cached(content_sha));
            changes.push(entry_proto);
            continue;
        }

        let (entry_proto, content_sha) = read_change_entry(&rel_str, abs_path, stamp.kind)?;
        if let Some(prev) = prev
            && prev.kind == stamp.kind
            && !prev.sha256.is_empty()
            && prev.sha256 == content_sha
        {
            next_files.insert(rel_str, stamp.into_cached(content_sha));
            continue;
        }
        next_files.insert(rel_str, stamp.into_cached(content_sha));
        changes.push(entry_proto);
    }

    for prev_path in files.keys() {
        if !seen_paths.contains(prev_path) {
            changes.push(ChangeEntry {
                path: prev_path.clone(),
                kind: ChangeKind::Delete as i32,
                content: Vec::new(),
                symlink_target: String::new(),
                executable: false,
                seq: 0,
                file_id: Vec::new(),
            });
        }
    }

    changes.sort_by(|a, b| a.path.cmp(&b.path));

    Ok(ScanResult {
        changes,
        next_files,
        scan_start_ns,
    })
}

/// Applies server-computed [`ChangeEntry`] mutations to `workspace_root` and updates `files`.
pub fn materialize_changes(
    workspace_root: &Path,
    files: &mut BTreeMap<String, CachedFile>,
    changes: &[ChangeEntry],
) -> Result<()> {
    validate_server_changes(changes)?;

    // Apply deletes deepest-first so nested paths are cleared before parent directories.
    let mut deletes: Vec<&ChangeEntry> = changes
        .iter()
        .filter(|c| c.kind == ChangeKind::Delete as i32)
        .collect();
    deletes.sort_by(|a, b| {
        b.path
            .matches('/')
            .count()
            .cmp(&a.path.matches('/').count())
            .then_with(|| a.path.cmp(&b.path))
    });

    for del in deletes {
        let abs = join_repo_path(workspace_root, &del.path);
        if verify_parent_dirs_safe_for_delete(workspace_root, abs.parent())? {
            remove_path_if_exists(&abs)?;
            prune_empty_parents(workspace_root, abs.parent());
        }
        files.remove(&del.path);
    }

    let mut writes: Vec<&ChangeEntry> = changes
        .iter()
        .filter(|c| c.kind != ChangeKind::Delete as i32)
        .collect();
    writes.sort_by(|a, b| a.path.cmp(&b.path));

    for entry in writes {
        let abs = join_repo_path(workspace_root, &entry.path);
        ensure_parent_dirs(workspace_root, abs.parent())?;
        remove_path_if_exists(&abs)?;

        let kind = ChangeKind::try_from(entry.kind).unwrap_or(ChangeKind::Unspecified);
        let content_sha = match kind {
            ChangeKind::File | ChangeKind::Executable => {
                let is_exec = kind == ChangeKind::Executable || entry.executable;
                fs::write(&abs, &entry.content)
                    .with_context(|| format!("failed to write {}", abs.display()))?;
                #[cfg(unix)]
                {
                    use std::os::unix::fs::PermissionsExt as _;
                    let cur_mode = fs::symlink_metadata(&abs)
                        .with_context(|| format!("failed to stat {}", abs.display()))?
                        .permissions()
                        .mode();
                    let next_mode = if is_exec {
                        cur_mode | ((cur_mode & 0o444) >> 2)
                    } else {
                        cur_mode & !0o111
                    };
                    if next_mode != cur_mode {
                        fs::set_permissions(&abs, fs::Permissions::from_mode(next_mode))
                            .with_context(|| format!("failed to set mode on {}", abs.display()))?;
                    }
                }
                let _ = is_exec;
                sha256_hex(&entry.content)
            }
            ChangeKind::Symlink => {
                create_symlink(&entry.symlink_target, &abs)?;
                sha256_hex(entry.symlink_target.as_bytes())
            }
            ChangeKind::Delete | ChangeKind::Unspecified => unreachable!("filtered above"),
        };

        let meta = fs::symlink_metadata(&abs)
            .with_context(|| format!("failed to lstat materialized {}", abs.display()))?;
        #[allow(unused_mut)]
        let mut stamp = stat_from_metadata(&meta);
        #[cfg(not(unix))]
        if matches!(kind, ChangeKind::File | ChangeKind::Executable)
            && (kind == ChangeKind::Executable || entry.executable)
            && stamp.kind == CachedKind::File
        {
            stamp.kind = CachedKind::Executable;
        }
        files.insert(entry.path.clone(), stamp.into_cached(content_sha));
    }

    Ok(())
}

#[cfg(any(not(unix), test))]
fn resolve_non_unix_kind(stat_kind: CachedKind, prev_kind: Option<CachedKind>) -> CachedKind {
    if stat_kind == CachedKind::File && prev_kind == Some(CachedKind::Executable) {
        CachedKind::Executable
    } else {
        stat_kind
    }
}

#[derive(Debug, Clone, Copy)]
struct RawStat {
    kind: CachedKind,
    len: u64,
    mtime_sec: i64,
    mtime_nsec: u32,
    ino: u64,
    dev: u64,
}

impl RawStat {
    fn into_cached(self, sha256: String) -> CachedFile {
        CachedFile {
            kind: self.kind,
            len: self.len,
            mtime_sec: self.mtime_sec,
            mtime_nsec: self.mtime_nsec,
            ino: self.ino,
            dev: self.dev,
            sha256,
        }
    }
}

fn stat_from_metadata(meta: &fs::Metadata) -> RawStat {
    let ft = meta.file_type();
    #[cfg(unix)]
    {
        use std::os::unix::fs::{MetadataExt as _, PermissionsExt as _};
        let kind = if ft.is_symlink() {
            CachedKind::Symlink
        } else if meta.permissions().mode() & 0o111 != 0 {
            CachedKind::Executable
        } else {
            CachedKind::File
        };
        RawStat {
            kind,
            len: meta.len(),
            mtime_sec: meta.mtime(),
            mtime_nsec: meta.mtime_nsec().clamp(0, 999_999_999) as u32,
            ino: meta.ino(),
            dev: meta.dev(),
        }
    }
    #[cfg(not(unix))]
    {
        let kind = if ft.is_symlink() {
            CachedKind::Symlink
        } else {
            CachedKind::File
        };
        let (mtime_sec, mtime_nsec) = meta
            .modified()
            .ok()
            .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
            .map(|d| (d.as_secs() as i64, d.subsec_nanos()))
            .unwrap_or((0, 0));
        RawStat {
            kind,
            len: meta.len(),
            mtime_sec,
            mtime_nsec,
            ino: 0,
            dev: 0,
        }
    }
}

fn read_change_entry(
    rel_path: &str,
    abs_path: &Path,
    kind: CachedKind,
) -> Result<(ChangeEntry, String)> {
    match kind {
        CachedKind::File | CachedKind::Executable => {
            let content = fs::read(abs_path)
                .with_context(|| format!("failed to read {}", abs_path.display()))?;
            let sha = sha256_hex(&content);
            let is_exec = kind == CachedKind::Executable;
            let proto_kind = if is_exec {
                ChangeKind::Executable
            } else {
                ChangeKind::File
            };
            Ok((
                ChangeEntry {
                    path: rel_path.to_string(),
                    kind: proto_kind as i32,
                    content,
                    symlink_target: String::new(),
                    executable: is_exec,
                    seq: 0,
                    file_id: Vec::new(),
                },
                sha,
            ))
        }
        CachedKind::Symlink => {
            let target = fs::read_link(abs_path)
                .with_context(|| format!("failed to readlink {}", abs_path.display()))?;
            let target_str = target.to_str().ok_or_else(|| {
                anyhow::anyhow!(
                    "symlink target at {} is not valid UTF-8",
                    abs_path.display()
                )
            })?;
            if target_str.contains('\0') {
                bail!("symlink target at {} contains NUL byte", abs_path.display());
            }
            let sha = sha256_hex(target_str.as_bytes());
            Ok((
                ChangeEntry {
                    path: rel_path.to_string(),
                    kind: ChangeKind::Symlink as i32,
                    content: Vec::new(),
                    symlink_target: target_str.to_string(),
                    executable: false,
                    seq: 0,
                    file_id: Vec::new(),
                },
                sha,
            ))
        }
    }
}

fn path_to_repo_string(rel: &Path) -> Result<String> {
    let mut parts = Vec::new();
    for comp in rel.components() {
        match comp {
            Component::Normal(os) => {
                let s = os.to_str().ok_or_else(|| {
                    anyhow::anyhow!("non-UTF-8 workspace path component: {}", rel.display())
                })?;
                parts.push(s);
            }
            other => {
                bail!("unexpected path component {other:?} in {}", rel.display());
            }
        }
    }
    Ok(parts.join("/"))
}

fn join_repo_path(root: &Path, rel: &str) -> PathBuf {
    let mut out = root.to_path_buf();
    for part in rel.split('/') {
        out.push(part);
    }
    out
}

fn verify_parent_dirs_safe_for_delete(
    workspace_root: &Path,
    parent: Option<&Path>,
) -> Result<bool> {
    let Some(parent) = parent else {
        return Ok(true);
    };
    if parent == workspace_root {
        return Ok(true);
    }
    let rel = parent
        .strip_prefix(workspace_root)
        .with_context(|| format!("parent {} escapes workspace root", parent.display()))?;
    let mut cur = workspace_root.to_path_buf();
    for comp in rel.components() {
        cur.push(comp);
        match fs::symlink_metadata(&cur) {
            Ok(meta) if meta.file_type().is_symlink() => {
                bail!(
                    "refusing to delete through symlinked parent directory {}",
                    cur.display()
                );
            }
            Ok(meta) if meta.file_type().is_dir() => {}
            Ok(_) => return Ok(false),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(false),
            Err(e) => {
                return Err(e).with_context(|| format!("failed to stat {}", cur.display()));
            }
        }
    }
    Ok(true)
}

fn ensure_parent_dirs(workspace_root: &Path, parent: Option<&Path>) -> Result<()> {
    let Some(parent) = parent else {
        return Ok(());
    };
    if parent == workspace_root {
        return Ok(());
    }
    let rel = parent
        .strip_prefix(workspace_root)
        .with_context(|| format!("parent {} escapes workspace root", parent.display()))?;
    let mut cur = workspace_root.to_path_buf();
    for comp in rel.components() {
        cur.push(comp);
        match fs::symlink_metadata(&cur) {
            Ok(meta) if meta.file_type().is_dir() => {}
            Ok(_) => {
                // Replace file or symlink where a directory now lives.
                fs::remove_file(&cur).with_context(|| {
                    format!("failed to replace file with dir {}", cur.display())
                })?;
                fs::create_dir(&cur)
                    .with_context(|| format!("failed to create dir {}", cur.display()))?;
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                fs::create_dir(&cur)
                    .with_context(|| format!("failed to create dir {}", cur.display()))?;
            }
            Err(e) => {
                return Err(e).with_context(|| format!("failed to stat {}", cur.display()));
            }
        }
    }
    Ok(())
}

fn remove_path_if_exists(path: &Path) -> Result<()> {
    match fs::symlink_metadata(path) {
        Ok(meta) => {
            if meta.file_type().is_dir() {
                fs::remove_dir_all(path)
                    .with_context(|| format!("failed to remove dir {}", path.display()))?;
            } else {
                fs::remove_file(path)
                    .with_context(|| format!("failed to remove file {}", path.display()))?;
            }
            Ok(())
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(e).with_context(|| format!("failed to stat {}", path.display())),
    }
}

fn prune_empty_parents(workspace_root: &Path, mut dir: Option<&Path>) {
    while let Some(d) = dir {
        if d == workspace_root || !d.starts_with(workspace_root) {
            break;
        }
        if fs::remove_dir(d).is_err() {
            break;
        }
        dir = d.parent();
    }
}

fn create_symlink(target: &str, link_path: &Path) -> Result<()> {
    #[cfg(unix)]
    {
        std::os::unix::fs::symlink(target, link_path).with_context(|| {
            format!(
                "failed to create symlink {} -> {target}",
                link_path.display()
            )
        })
    }
    #[cfg(not(unix))]
    {
        let _ = (target, link_path);
        bail!("symlink materialization is not supported on this platform")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::state::STATE_VERSION;

    fn empty_state() -> WorkspaceState {
        WorkspaceState {
            version: STATE_VERSION,
            server_url: "http://127.0.0.1:8080".to_string(),
            project_id: "p".to_string(),
            repo_id: "r".to_string(),
            workspace_name: "default".to_string(),
            workspace_id: "r/default".to_string(),
            wc_commit_id: String::new(),
            wc_change_id: String::new(),
            tree_id: jj_server_common::EMPTY_TREE_ID_HEX.to_string(),
            operation_id: String::new(),
            materialized: true,
            last_scan_ns: 0,
            files: BTreeMap::new(),
            detached_commit_id: None,
            detached_tree_id: String::new(),
            detached_files: BTreeMap::new(),
        }
    }

    #[test]
    fn detects_add_modify_same_size_racy_and_delete() {
        let dir = tempfile::tempdir().unwrap();
        let mut state = empty_state();

        // Add a file and an ignored control dir file.
        fs::create_dir_all(dir.path().join(".jj-server-thin")).unwrap();
        fs::write(dir.path().join(".jj-server-thin/state.json"), "{}").unwrap();
        fs::write(dir.path().join("hello.txt"), b"abcd").unwrap();

        let scan1 = scan_workspace(dir.path(), &state).unwrap();
        assert_eq!(scan1.changes.len(), 1);
        assert_eq!(scan1.changes[0].path, "hello.txt");
        assert_eq!(scan1.changes[0].content, b"abcd");

        state.files = scan1.next_files;
        state.last_scan_ns = scan1.scan_start_ns;

        // Clean scan produces zero changes.
        let scan2 = scan_workspace(dir.path(), &state).unwrap();
        assert!(scan2.changes.is_empty());

        // Immediate same-length overwrite inside racy-mtime window must still be detected.
        fs::write(dir.path().join("hello.txt"), b"wxyz").unwrap();
        let scan3 = scan_workspace(dir.path(), &state).unwrap();
        assert_eq!(scan3.changes.len(), 1);
        assert_eq!(scan3.changes[0].content, b"wxyz");

        state.files = scan3.next_files;
        state.last_scan_ns = scan3.scan_start_ns;

        // Delete file.
        fs::remove_file(dir.path().join("hello.txt")).unwrap();
        let scan4 = scan_workspace(dir.path(), &state).unwrap();
        assert_eq!(scan4.changes.len(), 1);
        assert_eq!(scan4.changes[0].kind, ChangeKind::Delete as i32);
    }

    #[test]
    fn materializes_and_rejects_unsafe_paths() {
        let dir = tempfile::tempdir().unwrap();
        let mut files = BTreeMap::new();

        // Reject traversal and reserved dirs before touching disk.
        let bad = vec![ChangeEntry {
            path: "../escape.txt".to_string(),
            kind: ChangeKind::File as i32,
            content: b"nope".to_vec(),
            symlink_target: String::new(),
            executable: false,
            seq: 0,
            file_id: Vec::new(),
        }];
        assert!(materialize_changes(dir.path(), &mut files, &bad).is_err());

        let reserved = vec![ChangeEntry {
            path: ".jj-server-thin/state.json".to_string(),
            kind: ChangeKind::File as i32,
            content: b"{}".to_vec(),
            symlink_target: String::new(),
            executable: false,
            seq: 0,
            file_id: Vec::new(),
        }];
        assert!(materialize_changes(dir.path(), &mut files, &reserved).is_err());

        // Materialize nested file + delete.
        let good = vec![ChangeEntry {
            path: "src/bin/tool.sh".to_string(),
            kind: ChangeKind::Executable as i32,
            content: b"#!/bin/sh\necho hi\n".to_vec(),
            symlink_target: String::new(),
            executable: true,
            seq: 0,
            file_id: Vec::new(),
        }];
        materialize_changes(dir.path(), &mut files, &good).unwrap();
        assert!(dir.path().join("src/bin/tool.sh").is_file());
        #[cfg(unix)]
        assert_eq!(
            files.get("src/bin/tool.sh").unwrap().kind,
            CachedKind::Executable
        );

        let del = vec![ChangeEntry {
            path: "src/bin/tool.sh".to_string(),
            kind: ChangeKind::Delete as i32,
            content: Vec::new(),
            symlink_target: String::new(),
            executable: false,
            seq: 0,
            file_id: Vec::new(),
        }];
        materialize_changes(dir.path(), &mut files, &del).unwrap();
        assert!(!dir.path().join("src/bin/tool.sh").exists());
        assert!(!dir.path().join("src").exists());
        assert!(files.is_empty());
    }

    #[cfg(unix)]
    #[test]
    fn materialize_delete_rejects_symlinked_parent_dir() {
        let ws = tempfile::tempdir().unwrap();
        let outside = tempfile::tempdir().unwrap();
        let victim = outside.path().join("victim.txt");
        fs::write(&victim, b"do not delete").unwrap();
        std::os::unix::fs::symlink(outside.path(), ws.path().join("linked")).unwrap();

        let mut files = BTreeMap::new();
        let del = vec![ChangeEntry {
            path: "linked/victim.txt".to_string(),
            kind: ChangeKind::Delete as i32,
            content: Vec::new(),
            symlink_target: String::new(),
            executable: false,
            seq: 0,
            file_id: Vec::new(),
        }];
        let err = materialize_changes(ws.path(), &mut files, &del).unwrap_err();
        assert!(err.to_string().contains("symlinked parent"));
        assert!(
            victim.is_file(),
            "file outside workspace must not be deleted"
        );
    }

    #[test]
    fn zero_last_scan_ns_fails_closed_and_rehashes() {
        let dir = tempfile::tempdir().unwrap();
        let file_path = dir.path().join("f.txt");
        fs::write(&file_path, b"new!").unwrap();

        let meta = fs::symlink_metadata(&file_path).unwrap();
        let stamp = stat_from_metadata(&meta);
        let mut state = empty_state();
        state.last_scan_ns = 0;
        // Cached entry matches all lstat fields (kind, len, mtime, ino, dev) but has old sha256.
        state
            .files
            .insert("f.txt".to_string(), stamp.into_cached(sha256_hex(b"old!")));

        let scan = scan_workspace(dir.path(), &state).unwrap();
        assert_eq!(scan.changes.len(), 1);
        assert_eq!(scan.changes[0].path, "f.txt");
        assert_eq!(scan.changes[0].content, b"new!");
    }

    #[test]
    fn reserved_dirs_match_case_insensitively() {
        for bad in [
            ".JJ-SERVER-THIN/state.json",
            "sub/.GIT/config",
            ".Jj/repo/store",
        ] {
            assert!(
                validate_workspace_rel_path(bad).is_err(),
                "expected {bad:?} to be rejected"
            );
        }
    }

    #[test]
    fn materialize_rejects_server_entries_with_file_id_reference() {
        let dir = tempfile::tempdir().unwrap();
        let mut files = BTreeMap::new();

        for (kind, content) in [
            (ChangeKind::File, Vec::new()),
            (ChangeKind::Executable, Vec::new()),
            (ChangeKind::File, b"inline".to_vec()),
        ] {
            let entries = vec![ChangeEntry {
                path: "external.bin".to_string(),
                kind: kind as i32,
                content,
                symlink_target: String::new(),
                executable: kind == ChangeKind::Executable,
                seq: 0,
                file_id: vec![0xab; jj_server_common::FILE_ID_LENGTH],
            }];
            let err = materialize_changes(dir.path(), &mut files, &entries).unwrap_err();
            assert!(
                err.to_string().contains("file_id"),
                "expected file_id rejection error, got: {err}"
            );
            assert!(
                !dir.path().join("external.bin").exists(),
                "must fail before writing a 0-byte file"
            );
        }
    }

    #[test]
    fn non_unix_kind_preserves_cached_executable_only_for_regular_files() {
        assert_eq!(
            resolve_non_unix_kind(CachedKind::File, Some(CachedKind::Executable)),
            CachedKind::Executable
        );
        assert_eq!(
            resolve_non_unix_kind(CachedKind::File, Some(CachedKind::File)),
            CachedKind::File
        );
        assert_eq!(
            resolve_non_unix_kind(CachedKind::File, None),
            CachedKind::File
        );
        assert_eq!(
            resolve_non_unix_kind(CachedKind::Symlink, Some(CachedKind::Executable)),
            CachedKind::Symlink
        );
    }

    #[test]
    fn validate_server_change_entry_rejects_empty_and_nul_symlink_targets() {
        for (target, expected) in [("", "empty symlink target"), ("bad\0target", "NUL byte")] {
            let entry = ChangeEntry {
                path: "link".to_string(),
                kind: ChangeKind::Symlink as i32,
                content: Vec::new(),
                symlink_target: target.to_string(),
                executable: false,
                seq: 0,
                file_id: Vec::new(),
            };
            let err = validate_server_change_entry(&entry).unwrap_err();
            assert!(
                err.to_string().contains(expected),
                "expected error containing {expected:?}, got: {err}"
            );
        }
    }
}
