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

//! Startup temp-file cleanup, namespace purging, and background L2 disk-quota LRU eviction.
//!
//! # Authority and Crash-Safety Ordering
//! Startup (`cleanup_stale_staging_files`) synchronously reaps stale `.tmp.*` files and
//! `.trash.*` purge directories in flat `staging/` without blocking listener bind on large
//! shard trees, and `prune_legacy_flat_scope_dirs` removes pre-v2 layouts. Background cleanup
//! (`spawn_startup_shard_tmp_cleanup_task`) and `evict_l2_to_budget` sweep stale shard `.tmp.*`
//! files (dead PID via `ESRCH` on Unix, or aged past `STALE_TEMP_GRACE_PERIOD`) and prune
//! emptied dirs. `evict_l2_to_budget` charges allocated blocks on Unix (`st_blocks * 512`
//! floored at `len`) and counts active `.tmp.*` files, evicting oversized (`> low_watermark`),
//! cold non-L1, then L1-resident objects down to 85%. RAM-only mode is a zero-I/O no-op.
//!
//! # Concurrency and Merge Invariants
//! `purge_namespace` holds `scope_io_lock.write()` only to bump `purge_epoch`, evict memory,
//! and atomically rename `scopes/<namespace_hex>` into `staging/.trash.<pid>.<seq>`, then runs
//! `remove_dir_all` outside the lock. L2 eviction never holds `l1`/`authorized` across I/O,
//! preserves `scope_io_lock -> l1 -> authorized`, verifies via `symlink_metadata` that walked
//! and pruned dirs are real directories, and prunes orphaned markers/empty dirs in short batches.
//!
//! # Cross-Process and RPC Boundaries
//! Live PIDs' fresh `.tmp.*` files and `.trash.*` dirs stay untouched for shared `<cache_dir>`
//! safety. Background sweeps poll a cooperative shutdown flag so exit finishes before releasing
//! `daemon.instance.lock`.

use std::collections::{HashMap, HashSet};
use std::ffi::OsString;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime};

use tokio::sync::watch;

use super::l1::{AuthKey, L1Partition};
use super::l2::{ensure_private_dir_within, is_regular_file};
use super::{CacheInner, CacheScope, ObjectKind, TEMP_SEQ, TwoTierCache};

/// Target usage percentage after an L2 disk-quota eviction sweep so sweeps do not thrash
/// on every subsequent write.
pub(super) const L2_EVICTION_LOW_WATERMARK_PERCENT: u64 = 85;

/// Computes the 85% low watermark target in bytes for `max_disk_bytes`.
pub(super) fn l2_low_watermark_bytes(max_disk_bytes: u64) -> u64 {
    (max_disk_bytes / 100)
        .saturating_mul(L2_EVICTION_LOW_WATERMARK_PERCENT)
        .saturating_add(
            ((max_disk_bytes % 100).saturating_mul(L2_EVICTION_LOW_WATERMARK_PERCENT)) / 100,
        )
}

/// Number of candidate orphaned scope auth markers verified and unlinked per
/// `scope_io_lock.write()` batch so concurrent readers and writers are never stalled for long.
const ORPHAN_PRUNE_BATCH_SIZE: usize = 32;

/// Number of candidate empty shard/scope directories climbed per `scope_io_lock.write()` batch
/// so concurrent writers are never stalled for long.
const EMPTY_DIR_PRUNE_BATCH_SIZE: usize = 32;

/// Interval between periodic background L2 disk-quota sweeps.
pub(super) const L2_EVICTION_PERIODIC_INTERVAL: Duration = Duration::from_secs(60);

/// Minimum cooldown between write-triggered background L2 sweeps so write bursts do not spin.
pub(super) const L2_EVICTION_MIN_COOLDOWN: Duration = Duration::from_secs(5);

/// Cap on the cumulative L2 write threshold that wakes the background eviction task early.
pub(super) const L2_EVICTION_MAX_WRITE_TRIGGER_BYTES: u64 = 64 * 1024 * 1024;

/// Summary returned by [`TwoTierCache::evict_l2_to_budget`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct EvictionStats {
    pub bytes_before: u64,
    pub bytes_after: u64,
    pub evicted_objects: u64,
    pub evicted_bytes: u64,
    pub orphaned_markers_removed: u64,
}

/// Grace period before sweeping malformed `.tmp.*` files or `.tmp.<pid>.*` files whose PID
/// still appears live (for example after PID reuse or a leaked same-process temp file).
pub(super) const STALE_TEMP_GRACE_PERIOD: Duration = Duration::from_secs(10 * 60);

/// Returns disk usage charged against the L2 quota for a regular file.
///
/// On Unix, accounts for allocated filesystem blocks (`st_blocks * 512`) so caches holding many
/// tiny objects cannot exceed `--max-disk-cache-mb` by an order of magnitude, while flooring at
/// logical `len()` so delayed allocation, inline data, or compression never undercount.
pub(super) fn entry_disk_bytes(meta: &fs::Metadata) -> u64 {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        meta.len().max(meta.blocks().saturating_mul(512))
    }
    #[cfg(not(unix))]
    {
        meta.len()
    }
}

/// Best-effort fast startup sweep removing crash-orphaned `.tmp.*` files and `.trash.*` purge
/// directories from the flat `<cache_dir>/staging` directory while leaving live daemons' fresh
/// entries untouched.
///
/// Sharded `objects/` and `scopes/` directories are swept asynchronously after listener bind
/// (via [`TwoTierCache::spawn_startup_shard_tmp_cleanup_task`]) and during periodic L2 eviction
/// so warm caches with many shards never stall daemon startup.
pub(super) fn cleanup_stale_staging_files(staging_dir: &Path) {
    let now = SystemTime::now();
    let _ = sweep_and_measure_staging_dir(staging_dir, now, None, &|| false);
}

/// Extracts the positive owning PID from a daemon temp or purge-trash entry name:
/// - `<cache_dir>/staging/.tmp.<pid>.<seq>`
/// - `<cache_dir>/staging/.trash.<pid>.<seq>`
/// - sharded `.tmp.<pid>.<seq>.<hex_id>`
fn parse_pid_scoped_entry(name: &str, prefix: &str) -> Option<u32> {
    let rest = name.strip_prefix(prefix)?;
    let (pid_str, after_pid) = rest.split_once('.')?;
    if pid_str.is_empty() || !pid_str.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let seq_str = match after_pid.split_once('.') {
        Some((seq, suffix)) => {
            if suffix.is_empty() {
                return None;
            }
            seq
        }
        None => after_pid,
    };
    if seq_str.is_empty() || !seq_str.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let pid: u32 = pid_str.parse().ok()?;
    if pid == 0 {
        return None;
    }
    #[cfg(unix)]
    libc::pid_t::try_from(pid).ok().filter(|&p| p > 0)?;
    Some(pid)
}

/// Extracts the positive owning PID from a daemon temp filename:
/// - `<cache_dir>/staging/.tmp.<pid>.<seq>`
/// - sharded `.tmp.<pid>.<seq>.<hex_id>`
#[cfg(test)]
pub(super) fn parse_temp_pid(name: &str) -> Option<u32> {
    parse_pid_scoped_entry(name, ".tmp.")
}

fn is_stale_pid_scoped_entry(
    name: &str,
    prefix: &str,
    meta: &fs::Metadata,
    now: SystemTime,
) -> bool {
    if !name.starts_with(prefix) {
        return false;
    }
    let is_expired = meta
        .modified()
        .ok()
        .and_then(|mtime| now.duration_since(mtime).ok())
        .is_some_and(|age| age >= STALE_TEMP_GRACE_PERIOD);
    match parse_pid_scoped_entry(name, prefix) {
        Some(pid) if pid == std::process::id() => is_expired,
        Some(pid) => {
            #[cfg(unix)]
            {
                is_pid_dead(pid) || is_expired
            }
            #[cfg(not(unix))]
            {
                let _ = pid;
                is_expired
            }
        }
        None => is_expired,
    }
}

/// Returns `true` when `name` is a `.tmp.*` file that is safe to unlink as crash-orphaned.
pub(super) fn is_stale_temp_file(name: &str, meta: &fs::Metadata, now: SystemTime) -> bool {
    is_stale_pid_scoped_entry(name, ".tmp.", meta, now)
}

/// Returns `true` when `name` is a `.trash.*` purge directory safe to reap as crash-orphaned.
pub(super) fn is_stale_trash_dir(name: &str, meta: &fs::Metadata, now: SystemTime) -> bool {
    is_stale_pid_scoped_entry(name, ".trash.", meta, now)
}

/// Sweeps stale `.tmp.*` files and `.trash.*` purge directories in `<cache_dir>/staging` and
/// returns the total disk bytes occupied by remaining regular files in `staging/`.
///
/// Entries whose filename appears in `active_trash_dirs` are owned by an in-flight same-process
/// `purge_namespace_blocking` call and are always skipped regardless of mtime.
pub(super) fn sweep_and_measure_staging_dir<C>(
    staging_dir: &Path,
    now: SystemTime,
    active_trash_dirs: Option<&Mutex<HashSet<OsString>>>,
    is_cancelled: &C,
) -> std::io::Result<u64>
where
    C: Fn() -> bool,
{
    if is_cancelled() || !is_real_dir(staging_dir)? {
        return Ok(0);
    }
    let entries = match fs::read_dir(staging_dir) {
        Ok(rd) => rd,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(0),
        Err(err) => return Err(err),
    };
    let mut total_bytes = 0u64;
    for entry_res in entries {
        if is_cancelled() {
            return Ok(total_bytes);
        }
        let Ok(entry) = entry_res else {
            continue;
        };
        let Ok(ft) = entry.file_type() else {
            continue;
        };
        let file_name = entry.file_name();
        if ft.is_dir() {
            if active_trash_dirs.is_some_and(|active| {
                active
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .contains(&file_name)
            }) {
                continue;
            }
            let Ok(meta) = entry.metadata() else {
                continue;
            };
            if let Some(name) = file_name.to_str()
                && is_stale_trash_dir(name, &meta, now)
            {
                let path = entry.path();
                if matches!(is_real_dir(&path), Ok(true)) {
                    match fs::remove_dir_all(&path) {
                        Ok(()) => continue,
                        Err(err) if err.kind() == std::io::ErrorKind::NotFound => continue,
                        Err(err) => {
                            tracing::warn!(
                                "failed to remove stale L2 trash directory {}: {err}",
                                path.display()
                            );
                        }
                    }
                }
            }
            continue;
        }
        if !ft.is_file() {
            continue;
        }
        let Ok(meta) = entry.metadata() else {
            continue;
        };
        if let Some(name) = file_name.to_str()
            && is_stale_temp_file(name, &meta, now)
        {
            match fs::remove_file(entry.path()) {
                Ok(()) => continue,
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => continue,
                Err(err) => {
                    tracing::warn!(
                        "failed to remove stale L2 staging file {}: {err}",
                        entry.path().display()
                    );
                }
            }
        }
        total_bytes = total_bytes.saturating_add(entry_disk_bytes(&meta));
    }
    Ok(total_bytes)
}

/// Cancellable walk over `<partition_path>/<kind>/<p1>/<p2>/` that removes stale `.tmp.*` files
/// without statting normal cached object files and records shard dirs emptied by the sweep.
fn sweep_stale_sharded_temps_in_partition<C>(
    partition_path: &Path,
    scoped_only: bool,
    now: SystemTime,
    empty_dirs: &mut HashSet<PathBuf>,
    is_cancelled: &C,
) -> std::io::Result<()>
where
    C: Fn() -> bool,
{
    let kinds = match fs::read_dir(partition_path) {
        Ok(rd) => rd,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(err) => return Err(err),
    };
    for kind_res in kinds {
        if is_cancelled() {
            return Ok(());
        }
        let Ok(kind_entry) = kind_res else {
            continue;
        };
        if !kind_entry.file_type().is_ok_and(|ft| ft.is_dir()) {
            continue;
        }
        let Some(kind) = kind_entry
            .file_name()
            .to_str()
            .and_then(ObjectKind::from_dir_name)
        else {
            continue;
        };
        if kind.is_scoped() != scoped_only {
            continue;
        }
        let kind_path = kind_entry.path();
        if !is_real_dir(&kind_path)? {
            continue;
        }
        let p1_entries = match fs::read_dir(&kind_path) {
            Ok(rd) => rd,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => continue,
            Err(err) => return Err(err),
        };
        for p1_res in p1_entries {
            if is_cancelled() {
                return Ok(());
            }
            let Ok(p1) = p1_res else {
                continue;
            };
            if !p1.file_type().is_ok_and(|ft| ft.is_dir()) {
                continue;
            }
            let p1_path = p1.path();
            if !is_real_dir(&p1_path)? {
                continue;
            }
            let p2_entries = match fs::read_dir(&p1_path) {
                Ok(rd) => rd,
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => continue,
                Err(err) => return Err(err),
            };
            for p2_res in p2_entries {
                if is_cancelled() {
                    return Ok(());
                }
                let Ok(p2) = p2_res else {
                    continue;
                };
                if !p2.file_type().is_ok_and(|ft| ft.is_dir()) {
                    continue;
                }
                let p2_path = p2.path();
                if !is_real_dir(&p2_path)? {
                    continue;
                }
                let files = match fs::read_dir(&p2_path) {
                    Ok(rd) => rd,
                    Err(err) if err.kind() == std::io::ErrorKind::NotFound => continue,
                    Err(err) => return Err(err),
                };
                let mut removed_any = false;
                let mut has_remaining_entry = false;
                for file_res in files {
                    if is_cancelled() {
                        return Ok(());
                    }
                    let Ok(file) = file_res else {
                        has_remaining_entry = true;
                        continue;
                    };
                    let file_name = file.file_name();
                    let Some(name) = file_name.to_str() else {
                        has_remaining_entry = true;
                        continue;
                    };
                    if !name.starts_with(".tmp.") {
                        has_remaining_entry = true;
                        continue;
                    }
                    if !file.file_type().is_ok_and(|ft| ft.is_file()) {
                        has_remaining_entry = true;
                        continue;
                    }
                    let Ok(meta) = file.metadata() else {
                        has_remaining_entry = true;
                        continue;
                    };
                    if is_stale_temp_file(name, &meta, now) {
                        match fs::remove_file(file.path()) {
                            Ok(()) => {
                                removed_any = true;
                                continue;
                            }
                            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                                removed_any = true;
                                continue;
                            }
                            Err(err) => {
                                tracing::warn!(
                                    "failed to remove stale L2 temp file {}: {err}",
                                    file.path().display()
                                );
                            }
                        }
                    }
                    has_remaining_entry = true;
                }
                if removed_any && !has_remaining_entry {
                    empty_dirs.insert(p2_path);
                }
            }
        }
    }
    Ok(())
}

/// Cancellable walk over `objects/<upstream_hex>/<kind>/<p1>/<p2>/` (`scoped_only == false`) or
/// `scopes/<namespace_hex>/<scope_hex>/<kind>/<p1>/<p2>/` (`scoped_only == true`) that removes
/// stale `.tmp.*` files without statting normal cached object files and records shard dirs
/// emptied by the sweep.
///
/// Only walks kinds that store object files under `root_dir` (`scoped_only == false` for shared
/// `objects/`, `scoped_only == true` for `scopes/` so 0-byte auth-marker trees are skipped).
fn sweep_stale_sharded_temps_under<C>(
    root_dir: &Path,
    scoped_only: bool,
    now: SystemTime,
    empty_dirs: &mut HashSet<PathBuf>,
    is_cancelled: &C,
) -> std::io::Result<()>
where
    C: Fn() -> bool,
{
    if is_cancelled() || !is_real_dir(root_dir)? {
        return Ok(());
    }
    let top_entries = match fs::read_dir(root_dir) {
        Ok(rd) => rd,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(err) => return Err(err),
    };
    for top_res in top_entries {
        if is_cancelled() {
            return Ok(());
        }
        let Ok(top_entry) = top_res else {
            continue;
        };
        if !top_entry.file_type().is_ok_and(|ft| ft.is_dir()) {
            continue;
        }
        let top_path = top_entry.path();
        if !is_real_dir(&top_path)? {
            continue;
        }
        if !scoped_only {
            sweep_stale_sharded_temps_in_partition(
                &top_path,
                false,
                now,
                empty_dirs,
                is_cancelled,
            )?;
            continue;
        }
        let scopes = match fs::read_dir(&top_path) {
            Ok(rd) => rd,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => continue,
            Err(err) => return Err(err),
        };
        for scope_res in scopes {
            if is_cancelled() {
                return Ok(());
            }
            let Ok(scope_entry) = scope_res else {
                continue;
            };
            if !scope_entry.file_type().is_ok_and(|ft| ft.is_dir()) {
                continue;
            }
            let scope_path = scope_entry.path();
            if !is_real_dir(&scope_path)? {
                continue;
            }
            sweep_stale_sharded_temps_in_partition(
                &scope_path,
                true,
                now,
                empty_dirs,
                is_cancelled,
            )?;
        }
    }
    Ok(())
}

#[cfg(unix)]
pub(super) fn is_pid_dead(pid: u32) -> bool {
    let Ok(pid_t) = libc::pid_t::try_from(pid) else {
        return false;
    };
    if pid_t <= 0 {
        return false;
    }
    // SAFETY: `kill(pid, 0)` with `pid > 0` delivers no signal and only probes process existence.
    let rc = unsafe { libc::kill(pid_t, 0) };
    rc == -1 && std::io::Error::last_os_error().raw_os_error() == Some(libc::ESRCH)
}

pub(super) const LEGACY_SCOPE_KIND_DIRS: [&str; 6] =
    ["commits", "trees", "symlinks", "blobs", "views", "ops"];

/// Removes pre-upgrade 1-level `scopes/<scope_hex>/<kind>/...` directories left behind before
/// the v2 `scopes/<namespace_hex>/<scope_hex>/<kind>/...` layout. New 2-level namespace
/// directories only contain 64-char hex `<scope_hex>` subdirectories, never direct
/// `ObjectKind` directory names.
pub(super) fn prune_legacy_flat_scope_dirs(scopes_dir: &Path) {
    let Ok(entries) = fs::read_dir(scopes_dir) else {
        return;
    };
    for entry in entries.flatten() {
        let Ok(ft) = entry.file_type() else {
            continue;
        };
        if !ft.is_dir() {
            continue;
        }
        let path = entry.path();
        let is_legacy = LEGACY_SCOPE_KIND_DIRS
            .iter()
            .any(|kind_dir| fs::symlink_metadata(path.join(kind_dir)).is_ok());
        if !is_legacy {
            continue;
        }
        match fs::remove_dir_all(&path) {
            Ok(()) => {}
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
            Err(err) => {
                tracing::warn!(
                    "failed to prune legacy flat scope directory {}: {err}",
                    path.display()
                );
            }
        }
    }
}

/// RAII guard marking `(upstream_url, namespace_id)` as having an in-flight purge so L1/L2
/// reads, on-disk authorization lookups, and cache write-backs treat the namespace as uncached
/// until disk deletion finishes (or the guard drops).
pub struct PendingPurgeGuard {
    inner: Arc<CacheInner>,
    namespace_hex: String,
    armed: bool,
}

impl PendingPurgeGuard {
    fn release(&mut self) {
        if !self.armed {
            return;
        }
        self.armed = false;
        let mut pending = self
            .inner
            .pending_purges
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if let Some(count) = pending.get_mut(&self.namespace_hex) {
            if *count <= 1 {
                pending.remove(&self.namespace_hex);
            } else {
                *count -= 1;
            }
        }
    }
}

impl Drop for PendingPurgeGuard {
    fn drop(&mut self) {
        self.release();
    }
}

struct ActiveTrashGuard<'a> {
    active: &'a Mutex<HashSet<OsString>>,
    name: Option<OsString>,
}

impl<'a> ActiveTrashGuard<'a> {
    fn register(active: &'a Mutex<HashSet<OsString>>, name: OsString) -> Self {
        active
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(name.clone());
        Self {
            active,
            name: Some(name),
        }
    }
}

impl Drop for ActiveTrashGuard<'_> {
    fn drop(&mut self) {
        if let Some(name) = self.name.take() {
            self.active
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .remove(&name);
        }
    }
}

/// Best-effort mtime refresh on a real directory without following symlinks so a staged
/// `.trash.<pid>.<seq>` directory does not inherit a stale mtime from a long-lived namespace.
fn refresh_dir_mtime_nofollow(path: &Path) {
    let target: PathBuf = path.components().collect();
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        if let Ok(dir) = fs::OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW)
            .open(&target)
        {
            let _ = dir.set_modified(SystemTime::now());
        }
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt;
        const FILE_WRITE_ATTRIBUTES: u32 = 0x0100;
        const FILE_FLAG_OPEN_REPARSE_POINT: u32 = 0x0020_0000;
        const FILE_FLAG_BACKUP_SEMANTICS: u32 = 0x0200_0000;
        if matches!(is_real_dir(&target), Ok(true))
            && let Ok(dir) = fs::OpenOptions::new()
                .access_mode(FILE_WRITE_ATTRIBUTES)
                .custom_flags(FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT)
                .open(&target)
        {
            let _ = dir.set_modified(SystemTime::now());
        }
    }
    #[cfg(not(any(unix, windows)))]
    {
        let _ = target;
    }
}

impl CacheInner {
    pub(super) fn purge_namespace_blocking(
        &self,
        namespace_hex: &str,
        mut pending_guard: Option<PendingPurgeGuard>,
    ) {
        let mut staged_trash: Option<(PathBuf, PathBuf, PathBuf, ActiveTrashGuard<'_>)> = None;
        {
            let _write_guard = self
                .scope_io_lock
                .write()
                .unwrap_or_else(|e| e.into_inner());
            self.purge_epoch.fetch_add(1, Ordering::AcqRel);
            self.evict_namespace_memory(namespace_hex);
            if let Some(l2_dir) = self.l2_dir.as_deref() {
                let scopes_dir = l2_dir.join("scopes");
                if !matches!(is_real_dir(l2_dir), Ok(true)) {
                    tracing::warn!(
                        "skipping L2 cache namespace purge because cache root {} is not a real directory",
                        l2_dir.display()
                    );
                } else if !matches!(is_real_dir(&scopes_dir), Ok(true)) {
                    tracing::warn!(
                        "skipping L2 cache namespace purge because scopes directory {} is not a real directory",
                        scopes_dir.display()
                    );
                } else {
                    let ns_dir = scopes_dir.join(namespace_hex);
                    match fs::symlink_metadata(&ns_dir) {
                        Ok(meta) if meta.file_type().is_symlink() => {
                            tracing::warn!(
                                "skipping L2 cache namespace purge because {} is a symlink",
                                ns_dir.display()
                            );
                        }
                        Ok(meta) if !meta.is_dir() => {
                            if let Err(err) = fs::remove_file(&ns_dir)
                                && err.kind() != std::io::ErrorKind::NotFound
                            {
                                tracing::warn!(
                                    "failed to remove non-directory L2 cache scope entry {}: {err}",
                                    ns_dir.display()
                                );
                            }
                        }
                        Ok(_) => {
                            let staging_dir = l2_dir.join("staging");
                            match ensure_private_dir_within(l2_dir, &staging_dir) {
                                Ok(()) => {
                                    let seq = TEMP_SEQ.fetch_add(1, Ordering::Relaxed);
                                    let trash_name = OsString::from(format!(
                                        ".trash.{}.{seq}",
                                        std::process::id()
                                    ));
                                    let dst = staging_dir.join(&trash_name);
                                    // Refresh mtime before renaming so a long-lived namespace
                                    // directory never enters `staging/` already grace-expired.
                                    refresh_dir_mtime_nofollow(&ns_dir);
                                    let trash_guard = ActiveTrashGuard::register(
                                        &self.active_trash_dirs,
                                        trash_name,
                                    );
                                    match fs::rename(&ns_dir, &dst) {
                                        Ok(()) => {
                                            staged_trash = Some((
                                                l2_dir.to_path_buf(),
                                                staging_dir,
                                                dst,
                                                trash_guard,
                                            ));
                                        }
                                        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
                                        Err(err) => {
                                            drop(trash_guard);
                                            if matches!(is_real_dir(l2_dir), Ok(true))
                                                && matches!(is_real_dir(&scopes_dir), Ok(true))
                                                && matches!(is_real_dir(&ns_dir), Ok(true))
                                            {
                                                tracing::warn!(
                                                    "failed to stage L2 cache scope directory {} into {}: {err}; falling back to in-place removal",
                                                    ns_dir.display(),
                                                    dst.display()
                                                );
                                                if let Err(rm_err) = fs::remove_dir_all(&ns_dir)
                                                    && rm_err.kind() != std::io::ErrorKind::NotFound
                                                {
                                                    tracing::warn!(
                                                        "failed to purge L2 cache scope directory {}: {rm_err}",
                                                        ns_dir.display()
                                                    );
                                                }
                                            } else {
                                                tracing::warn!(
                                                    "failed to stage L2 cache scope directory {} into {}: {err}; skipping in-place removal because path is no longer a real directory",
                                                    ns_dir.display(),
                                                    dst.display()
                                                );
                                            }
                                        }
                                    }
                                }
                                Err(err) if err.kind() == std::io::ErrorKind::PermissionDenied => {
                                    tracing::warn!(
                                        "skipping L2 cache namespace purge of {} because preparing staging directory {} was rejected: {err}",
                                        ns_dir.display(),
                                        staging_dir.display()
                                    );
                                }
                                Err(err) => {
                                    if matches!(is_real_dir(l2_dir), Ok(true))
                                        && matches!(is_real_dir(&scopes_dir), Ok(true))
                                        && matches!(is_real_dir(&ns_dir), Ok(true))
                                    {
                                        tracing::warn!(
                                            "failed to prepare L2 staging directory {} for purge of {}: {err}; falling back to in-place removal",
                                            staging_dir.display(),
                                            ns_dir.display()
                                        );
                                        if let Err(rm_err) = fs::remove_dir_all(&ns_dir)
                                            && rm_err.kind() != std::io::ErrorKind::NotFound
                                        {
                                            tracing::warn!(
                                                "failed to purge L2 cache scope directory {}: {rm_err}",
                                                ns_dir.display()
                                            );
                                        }
                                    } else {
                                        tracing::warn!(
                                            "failed to prepare L2 staging directory {} for purge of {}: {err}; skipping in-place removal because path is no longer a real directory",
                                            staging_dir.display(),
                                            ns_dir.display()
                                        );
                                    }
                                }
                            }
                        }
                        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
                        Err(err) => {
                            tracing::warn!(
                                "failed to inspect L2 cache scope directory {}: {err}",
                                ns_dir.display()
                            );
                        }
                    }
                }
            }
            if let Some(guard) = pending_guard.as_mut() {
                guard.release();
            }
        }

        if let Some((l2_dir, staging_dir, dir_to_remove, _trash_guard)) = staged_trash {
            if !matches!(is_real_dir(&l2_dir), Ok(true))
                || !matches!(is_real_dir(&staging_dir), Ok(true))
            {
                tracing::warn!(
                    "skipping staged L2 cache trash directory removal because cache/staging root for {} is not a real directory",
                    dir_to_remove.display()
                );
            } else if matches!(is_real_dir(&dir_to_remove), Ok(true)) {
                match fs::remove_dir_all(&dir_to_remove) {
                    Ok(()) => {}
                    Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
                    Err(err) => {
                        tracing::warn!(
                            "failed to remove staged L2 cache trash directory {}: {err}",
                            dir_to_remove.display()
                        );
                    }
                }
            } else if !matches!(
                fs::symlink_metadata(&dir_to_remove),
                Err(ref err) if err.kind() == std::io::ErrorKind::NotFound
            ) {
                tracing::warn!(
                    "skipping staged L2 cache trash directory removal because {} is not a real directory",
                    dir_to_remove.display()
                );
            }
        }
    }
}

pub(super) struct EvictionCandidate {
    path: PathBuf,
    size_bytes: u64,
    modified: SystemTime,
    partition_idx: usize,
    kind: ObjectKind,
    hex_id: String,
    l1_resident: bool,
    evicted: bool,
}

pub(super) struct ScopeAuthMarker {
    path: PathBuf,
    namespace_hex: String,
    scope_hex: String,
    kind: ObjectKind,
    hex_id: String,
}

/// Returns `Ok(true)` only when `path` itself (ignoring trailing slashes, without checking
/// ancestors above `path`) is an existing real directory and not a symlink.
fn is_real_dir(path: &Path) -> std::io::Result<bool> {
    let target: PathBuf = path.components().collect();
    match fs::symlink_metadata(&target) {
        Ok(meta) => Ok(!meta.file_type().is_symlink() && meta.is_dir()),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(err) => Err(err),
    }
}

pub(super) fn collect_child_dirs(dir: &Path) -> Vec<PathBuf> {
    if !is_real_dir(dir).unwrap_or(false) {
        return Vec::new();
    }
    let Ok(entries) = fs::read_dir(dir) else {
        return Vec::new();
    };
    entries
        .flatten()
        .filter(|e| e.file_type().is_ok_and(|ft| ft.is_dir()))
        .map(|e| e.path())
        .collect()
}

pub(super) fn collect_sharded_files<F, T, C>(
    kind_dir: &Path,
    now: SystemTime,
    empty_dirs: &mut HashSet<PathBuf>,
    is_cancelled: &C,
    mut on_file: F,
    mut on_active_tmp: T,
) -> std::io::Result<()>
where
    F: FnMut(PathBuf, String, fs::Metadata),
    T: FnMut(&fs::Metadata),
    C: Fn() -> bool,
{
    if is_cancelled() || !is_real_dir(kind_dir)? {
        return Ok(());
    }
    let p1_entries = match fs::read_dir(kind_dir) {
        Ok(rd) => rd,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(err) => return Err(err),
    };
    let mut kind_has_entry = false;
    for p1_res in p1_entries {
        if is_cancelled() {
            return Ok(());
        }
        kind_has_entry = true;
        let Ok(p1) = p1_res else {
            continue;
        };
        if !p1.file_type().is_ok_and(|ft| ft.is_dir()) {
            continue;
        }
        let p1_path = p1.path();
        if !is_real_dir(&p1_path)? {
            continue;
        }
        let p2_entries = match fs::read_dir(&p1_path) {
            Ok(rd) => rd,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => continue,
            Err(err) => return Err(err),
        };
        let mut p1_has_entry = false;
        for p2_res in p2_entries {
            if is_cancelled() {
                return Ok(());
            }
            p1_has_entry = true;
            let Ok(p2) = p2_res else {
                continue;
            };
            if !p2.file_type().is_ok_and(|ft| ft.is_dir()) {
                continue;
            }
            let p2_path = p2.path();
            if !is_real_dir(&p2_path)? {
                continue;
            }
            let files = match fs::read_dir(&p2_path) {
                Ok(rd) => rd,
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => continue,
                Err(err) => return Err(err),
            };
            let mut p2_has_entry = false;
            for file_res in files {
                if is_cancelled() {
                    return Ok(());
                }
                let Ok(file) = file_res else {
                    p2_has_entry = true;
                    continue;
                };
                if !file.file_type().is_ok_and(|ft| ft.is_file()) {
                    p2_has_entry = true;
                    continue;
                }
                let file_name = file.file_name();
                let Some(name) = file_name.to_str() else {
                    p2_has_entry = true;
                    continue;
                };
                let Ok(meta) = file.metadata() else {
                    p2_has_entry = true;
                    continue;
                };
                if name.starts_with('.') {
                    if is_stale_temp_file(name, &meta, now) {
                        match fs::remove_file(file.path()) {
                            Ok(()) => continue,
                            Err(err) if err.kind() == std::io::ErrorKind::NotFound => continue,
                            Err(err) => {
                                tracing::warn!(
                                    "failed to remove stale L2 temp file {}: {err}",
                                    file.path().display()
                                );
                            }
                        }
                    }
                    // Keep directories holding active in-flight `.tmp*` files or other dotfiles
                    // non-empty, and charge active `.tmp.*` files against the L2 disk quota.
                    p2_has_entry = true;
                    if name.starts_with(".tmp.") {
                        on_active_tmp(&meta);
                    }
                    continue;
                }
                p2_has_entry = true;
                on_file(file.path(), name.to_string(), meta);
            }
            if !p2_has_entry {
                empty_dirs.insert(p2_path);
            }
        }
        if !p1_has_entry {
            empty_dirs.insert(p1_path);
        }
    }
    if !kind_has_entry {
        empty_dirs.insert(kind_dir.to_path_buf());
    }
    Ok(())
}

#[derive(Default)]
pub(super) struct EvictionWalkState {
    partitions: Vec<L1Partition>,
    candidates: Vec<EvictionCandidate>,
    auth_markers: Vec<ScopeAuthMarker>,
    non_evictable_bytes: u64,
    empty_dirs: HashSet<PathBuf>,
}

pub(super) fn collect_shared_object_candidates<C>(
    objects_dir: &Path,
    now: SystemTime,
    walk: &mut EvictionWalkState,
    is_cancelled: &C,
) -> std::io::Result<()>
where
    C: Fn() -> bool,
{
    if is_cancelled() || !is_real_dir(objects_dir)? {
        return Ok(());
    }
    let upstreams = match fs::read_dir(objects_dir) {
        Ok(rd) => rd,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(err) => return Err(err),
    };
    for upstream_res in upstreams {
        if is_cancelled() {
            return Ok(());
        }
        let Ok(upstream) = upstream_res else {
            continue;
        };
        if !upstream.file_type().is_ok_and(|ft| ft.is_dir()) {
            continue;
        }
        let Some(upstream_hex) = upstream.file_name().to_str().map(ToOwned::to_owned) else {
            continue;
        };
        let upstream_path = upstream.path();
        if !is_real_dir(&upstream_path)? {
            continue;
        }
        let partition_idx = walk.partitions.len();
        walk.partitions.push(L1Partition::Shared { upstream_hex });
        let kind_entries = match fs::read_dir(&upstream_path) {
            Ok(rd) => rd,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => continue,
            Err(err) => return Err(err),
        };
        let mut upstream_has_entry = false;
        for kind_res in kind_entries {
            if is_cancelled() {
                return Ok(());
            }
            upstream_has_entry = true;
            let Ok(kind_entry) = kind_res else {
                continue;
            };
            if !kind_entry.file_type().is_ok_and(|ft| ft.is_dir()) {
                continue;
            }
            let kind_name = kind_entry.file_name();
            let Some(kind) = kind_name
                .to_str()
                .and_then(ObjectKind::from_dir_name)
                .filter(|k| !k.is_scoped())
            else {
                continue;
            };
            collect_sharded_files(
                &kind_entry.path(),
                now,
                &mut walk.empty_dirs,
                is_cancelled,
                |path, hex_id, meta| {
                    walk.candidates.push(EvictionCandidate {
                        path,
                        size_bytes: entry_disk_bytes(&meta),
                        modified: meta.modified().unwrap_or(SystemTime::UNIX_EPOCH),
                        partition_idx,
                        kind,
                        hex_id,
                        l1_resident: false,
                        evicted: false,
                    });
                },
                |meta| {
                    walk.non_evictable_bytes = walk
                        .non_evictable_bytes
                        .saturating_add(entry_disk_bytes(meta));
                },
            )?;
        }
        if !upstream_has_entry {
            walk.empty_dirs.insert(upstream_path);
        }
    }
    Ok(())
}

pub(super) fn collect_scoped_entries<C>(
    scopes_dir: &Path,
    now: SystemTime,
    walk: &mut EvictionWalkState,
    is_cancelled: &C,
) -> std::io::Result<()>
where
    C: Fn() -> bool,
{
    if is_cancelled() || !is_real_dir(scopes_dir)? {
        return Ok(());
    }
    let namespaces = match fs::read_dir(scopes_dir) {
        Ok(rd) => rd,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(err) => return Err(err),
    };
    for ns_res in namespaces {
        if is_cancelled() {
            return Ok(());
        }
        let Ok(ns_entry) = ns_res else {
            continue;
        };
        if !ns_entry.file_type().is_ok_and(|ft| ft.is_dir()) {
            continue;
        }
        let Some(namespace_hex) = ns_entry.file_name().to_str().map(ToOwned::to_owned) else {
            continue;
        };
        let ns_path = ns_entry.path();
        if !is_real_dir(&ns_path)? {
            continue;
        }
        let scopes = match fs::read_dir(&ns_path) {
            Ok(rd) => rd,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => continue,
            Err(err) => return Err(err),
        };
        let mut ns_has_entry = false;
        for scope_res in scopes {
            if is_cancelled() {
                return Ok(());
            }
            ns_has_entry = true;
            let Ok(scope_entry) = scope_res else {
                continue;
            };
            if !scope_entry.file_type().is_ok_and(|ft| ft.is_dir()) {
                continue;
            }
            let Some(scope_hex) = scope_entry.file_name().to_str().map(ToOwned::to_owned) else {
                continue;
            };
            let scope_path = scope_entry.path();
            if !is_real_dir(&scope_path)? {
                continue;
            }
            let partition_idx = walk.partitions.len();
            walk.partitions.push(L1Partition::Scoped {
                namespace_hex: namespace_hex.clone(),
                scope_hex: scope_hex.clone(),
            });
            let kinds = match fs::read_dir(&scope_path) {
                Ok(rd) => rd,
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => continue,
                Err(err) => return Err(err),
            };
            let mut scope_has_entry = false;
            for kind_res in kinds {
                if is_cancelled() {
                    return Ok(());
                }
                scope_has_entry = true;
                let Ok(kind_entry) = kind_res else {
                    continue;
                };
                if !kind_entry.file_type().is_ok_and(|ft| ft.is_dir()) {
                    continue;
                }
                let kind_name = kind_entry.file_name();
                let Some(kind) = kind_name.to_str().and_then(ObjectKind::from_dir_name) else {
                    continue;
                };
                if kind.is_scoped() {
                    collect_sharded_files(
                        &kind_entry.path(),
                        now,
                        &mut walk.empty_dirs,
                        is_cancelled,
                        |path, hex_id, meta| {
                            walk.candidates.push(EvictionCandidate {
                                path,
                                size_bytes: entry_disk_bytes(&meta),
                                modified: meta.modified().unwrap_or(SystemTime::UNIX_EPOCH),
                                partition_idx,
                                kind,
                                hex_id,
                                l1_resident: false,
                                evicted: false,
                            });
                        },
                        |meta| {
                            walk.non_evictable_bytes = walk
                                .non_evictable_bytes
                                .saturating_add(entry_disk_bytes(meta));
                        },
                    )?;
                } else {
                    collect_sharded_files(
                        &kind_entry.path(),
                        now,
                        &mut walk.empty_dirs,
                        is_cancelled,
                        |path, hex_id, _meta| {
                            walk.auth_markers.push(ScopeAuthMarker {
                                path,
                                namespace_hex: namespace_hex.clone(),
                                scope_hex: scope_hex.clone(),
                                kind,
                                hex_id,
                            });
                        },
                        |meta| {
                            walk.non_evictable_bytes = walk
                                .non_evictable_bytes
                                .saturating_add(entry_disk_bytes(meta));
                        },
                    )?;
                }
            }
            if !scope_has_entry {
                walk.empty_dirs.insert(scope_path);
            }
        }
        if !ns_has_entry {
            walk.empty_dirs.insert(ns_path);
        }
    }
    Ok(())
}

pub(super) fn prune_empty_dirs<C>(
    scope_io_lock: &std::sync::RwLock<()>,
    cache_dir: &Path,
    empty_dirs: HashSet<PathBuf>,
    objects_dir: &Path,
    scopes_dir: &Path,
    is_cancelled: &C,
) where
    C: Fn() -> bool,
{
    if empty_dirs.is_empty() || is_cancelled() {
        return;
    }
    let mut sorted: Vec<PathBuf> = empty_dirs.into_iter().collect();
    sorted.sort_by(|a, b| {
        b.components()
            .count()
            .cmp(&a.components().count())
            .then_with(|| a.cmp(b))
    });
    for batch in sorted.chunks(EMPTY_DIR_PRUNE_BATCH_SIZE) {
        if is_cancelled() {
            break;
        }
        // Every same-process caller of `ensure_private_dir_within` under `objects/` and `scopes/`
        // holds `scope_io_lock.read()`, so removing empty directories under `scope_io_lock.write()`
        // eliminates same-process races while `fs::remove_dir` atomically refuses non-empty dirs.
        let _scope_guard = scope_io_lock.write().unwrap_or_else(|e| e.into_inner());
        if !matches!(is_real_dir(cache_dir), Ok(true)) {
            break;
        }
        for dir in batch {
            if is_cancelled() {
                break;
            }
            let stop_root = if dir.starts_with(objects_dir) {
                objects_dir
            } else if dir.starts_with(scopes_dir) {
                scopes_dir
            } else {
                continue;
            };
            if !matches!(is_real_dir(stop_root), Ok(true)) {
                continue;
            }
            let Ok(rel) = dir.strip_prefix(stop_root) else {
                continue;
            };
            // Verify every component from `stop_root` down to `dir` via `symlink_metadata` so an
            // intermediate or leaf symlink swapped in after the walk is never traversed or removed.
            let mut cur = stop_root.to_path_buf();
            let mut verified_chain = Vec::new();
            let mut unsafe_component = false;
            for comp in rel.components() {
                match comp {
                    std::path::Component::Normal(part) => cur.push(part),
                    std::path::Component::CurDir => continue,
                    _ => {
                        unsafe_component = true;
                        break;
                    }
                }
                match fs::symlink_metadata(&cur) {
                    Ok(meta) if !meta.file_type().is_symlink() && meta.is_dir() => {
                        verified_chain.push(cur.clone());
                    }
                    Ok(_) => {
                        unsafe_component = true;
                        break;
                    }
                    Err(err) if err.kind() == std::io::ErrorKind::NotFound => break,
                    Err(_) => {
                        unsafe_component = true;
                        break;
                    }
                }
            }
            if unsafe_component {
                continue;
            }
            for path in verified_chain.into_iter().rev() {
                match fs::remove_dir(&path) {
                    Ok(()) => {}
                    Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
                    Err(_) => break,
                }
            }
        }
    }
}

pub(super) fn shared_object_exists_on_disk(
    upstream_dirs: &[PathBuf],
    kind: ObjectKind,
    hex_id: &str,
) -> bool {
    if !hex_id.is_ascii() || !hex_id.bytes().all(|b| b.is_ascii_hexdigit()) {
        return false;
    }
    let (p1, p2) = match (hex_id.get(0..2), hex_id.get(2..4)) {
        (Some(p1), Some(p2)) => (p1, p2),
        _ => ("00", "00"),
    };
    upstream_dirs
        .iter()
        .any(|u_dir| is_regular_file(&u_dir.join(kind.dir_name()).join(p1).join(p2).join(hex_id)))
}

impl TwoTierCache {
    /// Synchronously marks `(upstream_url, namespace_id)` as pending purge, advances
    /// `purge_epoch`, and clears in-memory L1 and authorization entries without blocking on disk
    /// I/O. Move the returned [`PendingPurgeGuard`] into [`Self::purge_namespace_with_guard`] or
    /// [`Self::purge_namespace_blocking_with_guard`] so L2 reads remain suppressed until disk
    /// deletion finishes.
    pub fn begin_pending_purge(&self, upstream_url: &str, namespace_id: &str) -> PendingPurgeGuard {
        let namespace_hex = CacheScope::namespace_hex_for(upstream_url, namespace_id);
        {
            let mut pending = self
                .inner
                .pending_purges
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            *pending.entry(namespace_hex.clone()).or_insert(0) += 1;
        }
        self.inner.purge_epoch.fetch_add(1, Ordering::AcqRel);
        self.inner.evict_namespace_memory(&namespace_hex);
        PendingPurgeGuard {
            inner: Arc::clone(&self.inner),
            namespace_hex,
            armed: true,
        }
    }

    /// Synchronously executes full L2 disk and memory namespace cleanup while holding
    /// `pending_guard` until deletion completes.
    pub fn purge_namespace_blocking_with_guard(
        &self,
        upstream_url: &str,
        namespace_id: &str,
        pending_guard: PendingPurgeGuard,
    ) {
        self.touch_activity();
        let namespace_hex = CacheScope::namespace_hex_for(upstream_url, namespace_id);
        self.inner
            .purge_namespace_blocking(&namespace_hex, Some(pending_guard));
    }

    /// Completes an asynchronous namespace purge started with [`Self::begin_pending_purge`],
    /// keeping L2 reads suppressed until `scopes/<namespace_hex>/` has been removed.
    pub async fn purge_namespace_with_guard(
        &self,
        upstream_url: &str,
        namespace_id: &str,
        pending_guard: PendingPurgeGuard,
    ) {
        self.touch_activity();
        let namespace_hex = CacheScope::namespace_hex_for(upstream_url, namespace_id);
        if self.inner.l2_dir.is_none() {
            self.inner
                .purge_namespace_blocking(&namespace_hex, Some(pending_guard));
            return;
        }
        let inner = Arc::clone(&self.inner);
        if let Err(err) = tokio::task::spawn_blocking(move || {
            inner.purge_namespace_blocking(&namespace_hex, Some(pending_guard));
        })
        .await
        {
            tracing::warn!("cache purge_namespace task failed: {err}");
        }
    }

    /// Evicts all scoped L1 entries (`Commit`, `View`, `Operation`), in-memory authorization
    /// markers, and on-disk `scopes/<namespace_hex>/` trees for `(upstream_url, namespace_id)`
    /// across all caller credentials while preserving shared content-addressed CAS payloads
    /// under `objects/<upstream_hex>/`.
    pub async fn purge_namespace(&self, upstream_url: &str, namespace_id: &str) {
        self.touch_activity();
        let namespace_hex = CacheScope::namespace_hex_for(upstream_url, namespace_id);
        if self.inner.l2_dir.is_none() {
            self.inner.purge_namespace_blocking(&namespace_hex, None);
            return;
        }
        let inner = Arc::clone(&self.inner);
        if let Err(err) = tokio::task::spawn_blocking(move || {
            inner.purge_namespace_blocking(&namespace_hex, None);
        })
        .await
        {
            tracing::warn!("cache purge_namespace task failed: {err}");
        }
    }

    /// Best-effort sweep removing crash-orphaned `.tmp.*` files under `objects/` and `scopes/`
    /// (scoped object kinds only, skipping 0-byte auth-marker trees) and pruning shard directories
    /// emptied by the sweep under `scope_io_lock`. No-op in RAM-only mode (`l2_dir` disabled).
    pub fn cleanup_stale_shard_temp_files(&self) {
        self.cleanup_stale_shard_temp_files_cancellable(|| false);
    }

    pub(crate) fn cleanup_stale_shard_temp_files_cancellable(
        &self,
        is_cancelled: impl Fn() -> bool,
    ) {
        let Some(cache_dir) = self.inner.l2_dir.as_deref() else {
            return;
        };
        if is_cancelled() || !matches!(is_real_dir(cache_dir), Ok(true)) {
            return;
        }
        let now = SystemTime::now();
        let objects_dir = cache_dir.join("objects");
        let scopes_dir = cache_dir.join("scopes");
        let mut empty_dirs = HashSet::new();
        let _ = sweep_stale_sharded_temps_under(
            &objects_dir,
            false,
            now,
            &mut empty_dirs,
            &is_cancelled,
        );
        let _ =
            sweep_stale_sharded_temps_under(&scopes_dir, true, now, &mut empty_dirs, &is_cancelled);
        if !empty_dirs.is_empty() && !is_cancelled() {
            prune_empty_dirs(
                &self.inner.scope_io_lock,
                cache_dir,
                empty_dirs,
                &objects_dir,
                &scopes_dir,
                &is_cancelled,
            );
        }
    }

    /// Spawns a one-shot background task after listener bind to sweep crash-orphaned `.tmp.*`
    /// files under `objects/` and `scopes/` without blocking daemon startup on large warm caches.
    /// Returns `None` in RAM-only mode (`l2_dir` disabled).
    pub fn spawn_startup_shard_tmp_cleanup_task(
        &self,
        mut shutdown_rx: watch::Receiver<bool>,
    ) -> Option<tokio::task::JoinHandle<()>> {
        self.inner.l2_dir.as_ref()?;
        let cache = self.clone();
        Some(tokio::spawn(async move {
            if *shutdown_rx.borrow() {
                return;
            }
            let cancelled = Arc::new(AtomicBool::new(false));
            let cancelled_bg = Arc::clone(&cancelled);
            let mut blocking_handle = tokio::task::spawn_blocking(move || {
                cache.cleanup_stale_shard_temp_files_cancellable(|| {
                    cancelled_bg.load(Ordering::Relaxed)
                });
            });
            let shutdown_triggered = tokio::select! {
                _ = &mut blocking_handle => false,
                _ = shutdown_rx.wait_for(|&v| v) => true,
            };
            if shutdown_triggered {
                cancelled.store(true, Ordering::Release);
                let _ = blocking_handle.await;
            }
        }))
    }

    /// Walks L2 object files under `objects/`, `scopes/`, and `staging/` (sweeping stale `.tmp.*`
    /// files, counting active `staging/` and shard `.tmp.*` files toward total disk usage without
    /// deleting them, and skipping `run/` and top-level daemon state files) and evicts cached
    /// objects when total disk usage exceeds `max_disk_bytes`, prioritizing oversized files
    /// (`> 85%` low watermark), then cold non-L1 files oldest-mtime-first, then L1-resident files,
    /// stopping once usage drops to or below 85% of `max_disk_bytes`. Also removes orphaned scope
    /// authorization markers whose referenced shared object exists neither in `objects/` nor in
    /// L1 and prunes empty shard/scope directory trees.
    ///
    /// Passing `max_disk_bytes == 0` disables automatic L2 disk-quota eviction and is a no-op.
    /// Also a no-op in RAM-only mode (`l2_dir` disabled). Never holds L1 or `authorized` mutexes
    /// across filesystem walks or deletions.
    pub fn evict_l2_to_budget(&self, max_disk_bytes: u64) -> std::io::Result<EvictionStats> {
        self.evict_l2_to_budget_cancellable(max_disk_bytes, || false)
    }

    pub(crate) fn evict_l2_to_budget_cancellable(
        &self,
        max_disk_bytes: u64,
        is_cancelled: impl Fn() -> bool,
    ) -> std::io::Result<EvictionStats> {
        let Some(cache_dir) = self.inner.l2_dir.as_deref() else {
            return Ok(EvictionStats::default());
        };
        if max_disk_bytes == 0 || is_cancelled() || !is_real_dir(cache_dir)? {
            return Ok(EvictionStats::default());
        }
        // Reset before walking so concurrent writes arriving during this sweep accumulate toward
        // the next write-volume trigger instead of being dropped when the sweep finishes.
        self.inner
            .l2_bytes_written_since_sweep
            .store(0, Ordering::Relaxed);

        let now = SystemTime::now();
        let objects_dir = cache_dir.join("objects");
        let scopes_dir = cache_dir.join("scopes");
        let staging_dir = cache_dir.join("staging");

        let mut walk = EvictionWalkState {
            non_evictable_bytes: sweep_and_measure_staging_dir(
                &staging_dir,
                now,
                Some(&self.inner.active_trash_dirs),
                &is_cancelled,
            )?,
            ..EvictionWalkState::default()
        };
        collect_shared_object_candidates(&objects_dir, now, &mut walk, &is_cancelled)?;
        collect_scoped_entries(&scopes_dir, now, &mut walk, &is_cancelled)?;
        if is_cancelled() {
            return Ok(EvictionStats::default());
        }
        let EvictionWalkState {
            partitions,
            mut candidates,
            auth_markers,
            non_evictable_bytes,
            mut empty_dirs,
        } = walk;

        let object_bytes = candidates
            .iter()
            .map(|c| c.size_bytes)
            .fold(0u64, u64::saturating_add);
        let bytes_before = object_bytes.saturating_add(non_evictable_bytes);
        let mut remaining_bytes = bytes_before;
        let mut evicted_objects = 0u64;
        let mut evicted_bytes = 0u64;

        if bytes_before > max_disk_bytes {
            let low_watermark = l2_low_watermark_bytes(max_disk_bytes);
            let l1_keys = self
                .inner
                .l1
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .snapshot_keys();
            let mut l1_snapshot: HashMap<L1Partition, HashMap<ObjectKind, HashSet<String>>> =
                HashMap::new();
            for (partition, kind, id) in l1_keys {
                l1_snapshot
                    .entry(partition)
                    .or_default()
                    .entry(kind)
                    .or_default()
                    .insert(hex::encode(id));
            }
            for cand in &mut candidates {
                cand.l1_resident = l1_snapshot
                    .get(&partitions[cand.partition_idx])
                    .and_then(|by_kind| by_kind.get(&cand.kind))
                    .is_some_and(|ids| ids.contains(&cand.hex_id));
            }

            candidates.sort_by(|a, b| {
                let a_oversized = a.size_bytes > low_watermark;
                let b_oversized = b.size_bytes > low_watermark;
                b_oversized
                    .cmp(&a_oversized)
                    .then_with(|| a.l1_resident.cmp(&b.l1_resident))
                    .then_with(|| a.modified.cmp(&b.modified))
                    .then_with(|| a.path.cmp(&b.path))
            });
            for cand in &mut candidates {
                if remaining_bytes <= low_watermark || is_cancelled() {
                    break;
                }
                match fs::remove_file(&cand.path) {
                    Ok(()) => {
                        cand.evicted = true;
                        remaining_bytes = remaining_bytes.saturating_sub(cand.size_bytes);
                        evicted_objects = evicted_objects.saturating_add(1);
                        evicted_bytes = evicted_bytes.saturating_add(cand.size_bytes);
                        if let Some(parent) = cand.path.parent() {
                            empty_dirs.insert(parent.to_path_buf());
                        }
                    }
                    Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                        cand.evicted = true;
                        remaining_bytes = remaining_bytes.saturating_sub(cand.size_bytes);
                        if let Some(parent) = cand.path.parent() {
                            empty_dirs.insert(parent.to_path_buf());
                        }
                    }
                    Err(err) => {
                        tracing::warn!(
                            "failed to evict L2 cache file {}: {err}",
                            cand.path.display()
                        );
                    }
                }
            }
        }

        let mut orphaned_markers_removed = 0u64;
        if !is_cancelled() {
            // Prune scope auth markers only once their referenced shared object exists in neither
            // L2 nor L1. Age-based pruning of `scopes/<namespace_hex>/<scope_hex>/` trees is
            // intentionally omitted because `CacheScope` hashes opaque auth headers (token TTL is
            // unknown), read hits do not refresh marker mtimes, and pruning active long-lived or
            // unauthenticated scopes would break warm L2 restart persistence.
            let surviving_shared: HashSet<(ObjectKind, &str)> = candidates
                .iter()
                .filter(|c| !c.evicted && !c.kind.is_scoped())
                .map(|c| (c.kind, c.hex_id.as_str()))
                .collect();

            let mut orphan_candidates: Vec<(ScopeAuthMarker, Option<Vec<u8>>)> = auth_markers
                .into_iter()
                .filter(|marker| !surviving_shared.contains(&(marker.kind, marker.hex_id.as_str())))
                .map(|marker| {
                    let decoded = hex::decode(&marker.hex_id).ok();
                    (marker, decoded)
                })
                .collect();

            if !orphan_candidates.is_empty() && !is_cancelled() {
                // Skip markers whose shared object is still live in L1 (for example L1-only
                // entries or L1-hot objects whose L2 file was evicted under a tight disk quota).
                let l1 = self.inner.l1.lock().unwrap_or_else(|e| e.into_inner());
                orphan_candidates.retain(|(marker, decoded_id)| {
                    !decoded_id
                        .as_deref()
                        .is_some_and(|id| l1.contains_shared(marker.kind, id))
                });
            }

            if !orphan_candidates.is_empty() && !is_cancelled() {
                // Pre-filter against disk outside `scope_io_lock` to avoid taking a write lock
                // for objects written concurrently after the initial walk.
                let upstream_dirs = collect_child_dirs(&objects_dir);
                orphan_candidates.retain(|(marker, _)| {
                    !shared_object_exists_on_disk(&upstream_dirs, marker.kind, &marker.hex_id)
                });
            }

            // Re-verify L1 residency and on-disk existence in short `scope_io_lock.write()`
            // batches so concurrent `insert_verified_with_epoch` / `commit_staged_disk_file`
            // writes cannot race with orphan pruning. Never hold `l1` or `authorized` across
            // filesystem I/O (lock order: `scope_io_lock -> l1 -> authorized`).
            for batch in orphan_candidates.chunks(ORPHAN_PRUNE_BATCH_SIZE) {
                if is_cancelled() {
                    break;
                }
                let _scope_guard = self
                    .inner
                    .scope_io_lock
                    .write()
                    .unwrap_or_else(|e| e.into_inner());
                let upstream_dirs = collect_child_dirs(&objects_dir);
                let l1_present: Vec<bool> = {
                    let l1 = self.inner.l1.lock().unwrap_or_else(|e| e.into_inner());
                    batch
                        .iter()
                        .map(|(marker, decoded_id)| {
                            decoded_id
                                .as_deref()
                                .is_some_and(|id| l1.contains_shared(marker.kind, id))
                        })
                        .collect()
                };
                let mut batch_pruned_auth_keys: Vec<AuthKey> = Vec::new();
                for ((marker, decoded_id), in_l1) in batch.iter().zip(l1_present) {
                    if is_cancelled() {
                        break;
                    }
                    if in_l1
                        || shared_object_exists_on_disk(&upstream_dirs, marker.kind, &marker.hex_id)
                    {
                        continue;
                    }
                    match fs::remove_file(&marker.path) {
                        Ok(()) => {
                            orphaned_markers_removed = orphaned_markers_removed.saturating_add(1);
                            if let Some(parent) = marker.path.parent() {
                                empty_dirs.insert(parent.to_path_buf());
                            }
                            if let Some(id_bytes) = decoded_id {
                                batch_pruned_auth_keys.push((
                                    marker.namespace_hex.clone(),
                                    marker.scope_hex.clone(),
                                    marker.kind,
                                    id_bytes.clone(),
                                ));
                            }
                        }
                        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                            if let Some(parent) = marker.path.parent() {
                                empty_dirs.insert(parent.to_path_buf());
                            }
                            if let Some(id_bytes) = decoded_id {
                                batch_pruned_auth_keys.push((
                                    marker.namespace_hex.clone(),
                                    marker.scope_hex.clone(),
                                    marker.kind,
                                    id_bytes.clone(),
                                ));
                            }
                        }
                        Err(err) => {
                            tracing::warn!(
                                "failed to remove orphaned L2 auth marker {}: {err}",
                                marker.path.display()
                            );
                        }
                    }
                }
                if !batch_pruned_auth_keys.is_empty() {
                    let mut auth = self
                        .inner
                        .authorized
                        .lock()
                        .unwrap_or_else(|e| e.into_inner());
                    for key in batch_pruned_auth_keys {
                        auth.pop(&key);
                    }
                }
            }
        }

        if !is_cancelled() {
            prune_empty_dirs(
                &self.inner.scope_io_lock,
                cache_dir,
                empty_dirs,
                &objects_dir,
                &scopes_dir,
                &is_cancelled,
            );
        }

        if evicted_objects > 0 {
            self.inner
                .l2_evicted_objects
                .fetch_add(evicted_objects, Ordering::Relaxed);
            self.inner
                .l2_evicted_bytes
                .fetch_add(evicted_bytes, Ordering::Relaxed);
        }

        Ok(EvictionStats {
            bytes_before,
            bytes_after: remaining_bytes,
            evicted_objects,
            evicted_bytes,
            orphaned_markers_removed,
        })
    }

    /// Spawns a background Tokio task that enforces `max_disk_bytes` periodically (every 60s)
    /// and wakes early once cumulative L2 writes reach `min(max_disk_bytes / 10, 64 MiB)` with
    /// a cooldown between sweeps. Returns `None` when `max_disk_bytes == 0` or the cache is in
    /// RAM-only mode (`l2_dir` disabled).
    pub fn spawn_l2_eviction_task<F>(
        &self,
        max_disk_bytes: u64,
        mut shutdown_rx: watch::Receiver<bool>,
        on_evicted: F,
    ) -> Option<tokio::task::JoinHandle<()>>
    where
        F: Fn() + Send + 'static,
    {
        if max_disk_bytes == 0 || self.inner.l2_dir.is_none() {
            self.inner
                .l2_sweep_trigger_bytes
                .store(0, Ordering::Relaxed);
            return None;
        }
        let trigger_bytes = (max_disk_bytes / 10).clamp(1, L2_EVICTION_MAX_WRITE_TRIGGER_BYTES);
        self.inner
            .l2_sweep_trigger_bytes
            .store(trigger_bytes, Ordering::Relaxed);
        let cache = self.clone();
        Some(tokio::spawn(async move {
            let mut last_sweep: Option<Instant> = None;
            loop {
                let woken_by_write = tokio::select! {
                    _ = shutdown_rx.wait_for(|&v| v) => break,
                    _ = tokio::time::sleep(L2_EVICTION_PERIODIC_INTERVAL) => false,
                    _ = cache.inner.l2_eviction_notify.notified() => true,
                };
                if woken_by_write && let Some(prev) = last_sweep {
                    let elapsed = prev.elapsed();
                    if elapsed < L2_EVICTION_MIN_COOLDOWN {
                        let remaining = L2_EVICTION_MIN_COOLDOWN - elapsed;
                        tokio::select! {
                            _ = shutdown_rx.wait_for(|&v| v) => break,
                            _ = tokio::time::sleep(remaining) => {}
                        }
                    }
                }
                if *shutdown_rx.borrow() {
                    break;
                }
                let cancelled = Arc::new(AtomicBool::new(false));
                let cancelled_bg = Arc::clone(&cancelled);
                let sweep_cache = cache.clone();
                let mut blocking_handle = tokio::task::spawn_blocking(move || {
                    sweep_cache.evict_l2_to_budget_cancellable(max_disk_bytes, || {
                        cancelled_bg.load(Ordering::Relaxed)
                    })
                });
                let sweep_res = tokio::select! {
                    res = &mut blocking_handle => Some(res),
                    _ = shutdown_rx.wait_for(|&v| v) => None,
                };
                let sweep_res = match sweep_res {
                    Some(res) => res,
                    None => {
                        cancelled.store(true, Ordering::Release);
                        // Wait for the blocking sweep thread to observe `cancelled` and exit so
                        // `run_daemon` does not drop `daemon.instance.lock` while files are still
                        // being unlinked.
                        blocking_handle.await
                    }
                };
                match sweep_res {
                    Ok(Ok(stats)) => {
                        if stats.evicted_objects > 0 || stats.orphaned_markers_removed > 0 {
                            tracing::info!(
                                "L2 disk cache eviction removed {} objects ({} bytes) and {} orphaned markers ({} -> {} bytes)",
                                stats.evicted_objects,
                                stats.evicted_bytes,
                                stats.orphaned_markers_removed,
                                stats.bytes_before,
                                stats.bytes_after,
                            );
                            on_evicted();
                        }
                    }
                    Ok(Err(err)) => {
                        tracing::warn!("L2 disk cache eviction sweep failed: {err}");
                    }
                    Err(err) => {
                        tracing::warn!("L2 disk cache eviction task failed: {err}");
                    }
                }
                if cancelled.load(Ordering::Acquire) || *shutdown_rx.borrow() {
                    break;
                }
                last_sweep = Some(Instant::now());
            }
        }))
    }
}
