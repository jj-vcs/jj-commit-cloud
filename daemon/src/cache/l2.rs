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

//! Optional content-addressed L2 disk storage, private file permissions, validation, and ranged reads.
//!
//! # Authority and Crash-Safety Ordering
//! When `l2_dir` is configured, `write_l2_atomic` skips redundant rewrites only for small
//! (`<= MAX_L1_OBJECT_BYTES`) payloads when `dst` is already a private regular file with identical
//! bytes; larger or differing entries are written to a process-unique temp file created with
//! `create_new` and mode `0600` on Unix and renamed atomically into sharded directories under
//! `0700` cache roots. Small (`<= MAX_L1_OBJECT_BYTES`) entries skip `sync_all` because unary L2
//! reads and small `File` reads validate blob SHA-1 or protobuf structure and discard invalid
//! entries as cache misses, whereas `> MAX_L1_OBJECT_BYTES` entries call `sync_all` before rename.
//! Scope auth markers are created directly with `create_new` (`0600`). When `l2_dir` is `None`
//! (RAM-only mode), all L2 path lookups and disk I/O short-circuit.
//!
//! # Cross-Process and RPC Boundaries
//! `read_cached_file_range` streams L1 or L2 file slices in 64 KiB chunks over a bounded
//! `mpsc` channel without loading large (`> MAX_L1_OBJECT_BYTES`) blobs into RAM. Large L2
//! blobs rely on write-time SHA-1 verification and discard the cached file if a ranged read
//! hits `UnexpectedEof` truncation.

use std::fs;
use std::io::{Read as _, Seek as _, SeekFrom, Write as _};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, SystemTime};

use bytes::Bytes;
use jj_server_common::backend::{Commit, ReadTreeResponse};
use jj_server_common::op_store::{Operation, View};
use prost::Message;
use sha1::{Digest, Sha1};
use tokio::io::{AsyncReadExt, AsyncSeekExt};
use tokio::sync::mpsc;

use super::{
    CACHE_STREAM_CHANNEL_CAPACITY, CACHE_STREAM_CHUNK_BYTES, CacheInner, CacheRangeError,
    CacheScope, MAX_L1_OBJECT_BYTES, MAX_OBJECT_ID_BYTES, ObjectKind, TEMP_SEQ, TwoTierCache,
};

impl TwoTierCache {
    /// Streams a byte-range slice `[offset .. offset + max_bytes]` from L1 or L2 disk CAS in
    /// bounded `64 KiB` frames if the blob is cached and authorized for `scope`, returning `None`
    /// on a cold miss.
    pub async fn read_cached_file_range(
        &self,
        scope: &CacheScope,
        file_id: &[u8],
        offset: u64,
        max_bytes: u64,
    ) -> Result<Option<mpsc::Receiver<Result<Vec<u8>, std::io::Error>>>, CacheRangeError> {
        self.touch_activity();
        if !is_valid_object_id(file_id) || self.inner.is_pending_purge(&scope.namespace_hex) {
            return Ok(None);
        }

        let start_epoch = self.purge_epoch();
        let key = CacheInner::l1_key(scope, ObjectKind::File, file_id);
        if self.inner.uses_l1_coupled_auth() {
            let Some(hit) =
                self.inner
                    .lookup_l1_if_authorized_in_memory(scope, ObjectKind::File, file_id)
            else {
                return Ok(None);
            };
            let total_len = hit.len() as u64;
            if offset > total_len {
                return Err(CacheRangeError::OffsetOutOfRange { offset, total_len });
            }
            return Ok(Some(stream_bytes_range(hit, offset, max_bytes)));
        }
        let in_memory_authorized =
            self.inner
                .is_authorized_in_memory(scope, ObjectKind::File, file_id);
        if in_memory_authorized
            && let Some(hit) = self
                .inner
                .l1
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .get(&key)
        {
            self.inner.l1_hits.fetch_add(1, Ordering::Relaxed);
            let total_len = hit.len() as u64;
            if offset > total_len {
                return Err(CacheRangeError::OffsetOutOfRange { offset, total_len });
            }
            return Ok(Some(stream_bytes_range(hit, offset, max_bytes)));
        }

        if !in_memory_authorized {
            if self.inner.l2_dir.is_none() {
                return Ok(None);
            }
            let inner = Arc::clone(&self.inner);
            let scope_cloned = scope.clone();
            let id_vec = file_id.to_vec();
            let authorized = tokio::task::spawn_blocking(move || {
                inner.is_authorized(&scope_cloned, ObjectKind::File, &id_vec)
            })
            .await
            .map_err(|err| CacheRangeError::Io(std::io::Error::other(err)))?;
            if !authorized
                || self.inner.is_pending_purge(&scope.namespace_hex)
                || self.purge_epoch() != start_epoch
            {
                return Ok(None);
            }
            if let Some(hit) = self
                .inner
                .l1
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .get(&key)
            {
                self.inner.l1_hits.fetch_add(1, Ordering::Relaxed);
                let total_len = hit.len() as u64;
                if offset > total_len {
                    return Err(CacheRangeError::OffsetOutOfRange { offset, total_len });
                }
                return Ok(Some(stream_bytes_range(hit, offset, max_bytes)));
            }
        }

        let Some(path) = self
            .inner
            .shared_object_path(scope, ObjectKind::File, file_id)
        else {
            return Ok(None);
        };

        enum L2FileRead {
            Miss,
            Small(Bytes),
            Large {
                file: fs::File,
                path: PathBuf,
                total_len: u64,
            },
        }

        let id_vec = file_id.to_vec();
        let inner_for_read = Arc::clone(&self.inner);
        let scope_for_read = scope.clone();
        let key_for_read = key;
        let l2_read = tokio::task::spawn_blocking(move || -> std::io::Result<L2FileRead> {
            let Ok(mut file) = fs::File::open(&path) else {
                return Ok(L2FileRead::Miss);
            };
            let meta = file.metadata()?;
            if !meta.is_file() {
                return Ok(L2FileRead::Miss);
            }
            let total_len = meta.len();
            if total_len <= MAX_L1_OBJECT_BYTES as u64 {
                let mut all = Vec::with_capacity(total_len as usize);
                (&mut file).take(total_len + 1).read_to_end(&mut all)?;
                if all.len() as u64 != total_len || !matches_git_blob_id(&id_vec, &all) {
                    discard_invalid_l2_entry(&path);
                    return Ok(L2FileRead::Miss);
                }
                maybe_refresh_l2_mtime(&file, &path, &meta);
                let bytes = Bytes::from(all);
                // Promote into L1 under `scope_io_lock.read()` only while the scope stays
                // authorized and unpurged, so concurrent orphan pruning or namespace purging
                // cannot strand an unauthorized entry in L1.
                let _scope_guard = inner_for_read
                    .scope_io_lock
                    .read()
                    .unwrap_or_else(|e| e.into_inner());
                if !inner_for_read.is_pending_purge(&scope_for_read.namespace_hex)
                    && inner_for_read.purge_epoch.load(Ordering::Acquire) == start_epoch
                    && inner_for_read.is_authorized_in_memory(
                        &scope_for_read,
                        ObjectKind::File,
                        &id_vec,
                    )
                {
                    inner_for_read
                        .l1
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .put(key_for_read, bytes.clone());
                }
                return Ok(L2FileRead::Small(bytes));
            }
            maybe_refresh_l2_mtime(&file, &path, &meta);
            Ok(L2FileRead::Large {
                file,
                path,
                total_len,
            })
        })
        .await
        .map_err(|err| CacheRangeError::Io(std::io::Error::other(err)))??;

        let (mut file, path, total_len) = match l2_read {
            L2FileRead::Miss => return Ok(None),
            L2FileRead::Small(bytes) => {
                if self.inner.is_pending_purge(&scope.namespace_hex)
                    || self.purge_epoch() != start_epoch
                {
                    return Ok(None);
                }
                self.inner.l2_hits.fetch_add(1, Ordering::Relaxed);
                let actual_len = bytes.len() as u64;
                if offset > actual_len {
                    return Err(CacheRangeError::OffsetOutOfRange {
                        offset,
                        total_len: actual_len,
                    });
                }
                return Ok(Some(stream_bytes_range(bytes, offset, max_bytes)));
            }
            L2FileRead::Large {
                file,
                path,
                total_len,
            } => {
                if self.inner.is_pending_purge(&scope.namespace_hex)
                    || self.purge_epoch() != start_epoch
                {
                    return Ok(None);
                }
                self.inner.l2_hits.fetch_add(1, Ordering::Relaxed);
                (tokio::fs::File::from_std(file), path, total_len)
            }
        };

        if offset > total_len {
            return Err(CacheRangeError::OffsetOutOfRange { offset, total_len });
        }
        if offset == total_len {
            let (_tx, rx) = mpsc::channel(1);
            return Ok(Some(rx));
        }
        file.seek(SeekFrom::Start(offset)).await?;
        let remaining = if max_bytes == 0 {
            total_len - offset
        } else {
            max_bytes.min(total_len - offset)
        };
        let (tx, rx) = mpsc::channel(CACHE_STREAM_CHANNEL_CAPACITY);
        tokio::spawn(async move {
            let mut remaining = remaining;
            while remaining > 0 {
                let to_read = remaining.min(CACHE_STREAM_CHUNK_BYTES as u64) as usize;
                let mut buf = vec![0u8; to_read];
                match file.read(&mut buf).await {
                    Ok(0) => {
                        // Unexpected EOF means the L2 file was truncated or torn; discard before
                        // surfacing the error so subsequent reads refetch.
                        discard_invalid_l2_entry_async(path).await;
                        let _ = tx
                            .send(Err(std::io::Error::new(
                                std::io::ErrorKind::UnexpectedEof,
                                format!(
                                    "cached L2 blob truncated with {remaining} bytes remaining"
                                ),
                            )))
                            .await;
                        return;
                    }
                    Ok(n) => {
                        buf.truncate(n);
                        remaining -= n as u64;
                        if tx.send(Ok(buf)).await.is_err() {
                            return;
                        }
                    }
                    Err(err) if err.kind() == std::io::ErrorKind::Interrupted => continue,
                    Err(err) => {
                        let _ = tx.send(Err(err)).await;
                        return;
                    }
                }
            }
        });
        Ok(Some(rx))
    }
}

impl CacheInner {
    pub(super) fn record_l2_bytes_written(&self, bytes: u64) {
        if bytes == 0 {
            return;
        }
        let prev = self
            .l2_bytes_written_since_sweep
            .fetch_add(bytes, Ordering::Relaxed);
        let threshold = self.l2_sweep_trigger_bytes.load(Ordering::Relaxed);
        if threshold > 0 && prev.saturating_add(bytes) >= threshold {
            self.l2_eviction_notify.notify_one();
        }
    }

    pub(super) fn object_path(
        &self,
        scope: &CacheScope,
        kind: ObjectKind,
        id_bytes: &[u8],
    ) -> Option<PathBuf> {
        if kind.is_scoped() {
            self.scoped_path(scope, kind, id_bytes)
        } else {
            self.shared_object_path(scope, kind, id_bytes)
        }
    }

    pub(super) fn shared_object_path(
        &self,
        scope: &CacheScope,
        kind: ObjectKind,
        id_bytes: &[u8],
    ) -> Option<PathBuf> {
        let l2_dir = self.l2_dir.as_deref()?;
        let (p1, p2, hex_id) = sharded_hex_parts(id_bytes);
        Some(
            l2_dir
                .join("objects")
                .join(&scope.upstream_hex)
                .join(kind.dir_name())
                .join(p1)
                .join(p2)
                .join(hex_id),
        )
    }

    pub(super) fn scoped_path(
        &self,
        scope: &CacheScope,
        kind: ObjectKind,
        id_bytes: &[u8],
    ) -> Option<PathBuf> {
        let l2_dir = self.l2_dir.as_deref()?;
        let (p1, p2, hex_id) = sharded_hex_parts(id_bytes);
        Some(
            l2_dir
                .join("scopes")
                .join(&scope.namespace_hex)
                .join(&scope.scope_hex)
                .join(kind.dir_name())
                .join(p1)
                .join(p2)
                .join(hex_id),
        )
    }

    pub(super) fn blob_size(&self, scope: &CacheScope, file_id: &[u8]) -> Option<u64> {
        if !is_valid_object_id(file_id) || self.is_pending_purge(&scope.namespace_hex) {
            return None;
        }
        let key = Self::l1_key(scope, ObjectKind::File, file_id);
        if self.uses_l1_coupled_auth() {
            return self
                .l1
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .peek_authorized_len(&key, &scope.scope_hex);
        }
        if !self.is_authorized(scope, ObjectKind::File, file_id) {
            return None;
        }
        if let Some(len) = self
            .l1
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .peek_len(&key)
        {
            return Some(len);
        }
        let path = self.shared_object_path(scope, ObjectKind::File, file_id)?;
        let meta = fs::metadata(path).ok()?;
        if !meta.is_file() {
            return None;
        }
        let len = meta.len();
        // An empty entry for a non-empty blob is a torn write, not a size.
        (len > 0 || matches_git_blob_id(file_id, b"")).then_some(len)
    }

    /// Persists `data` atomically to `dst`, skipping the rewrite only when
    /// `data.len() <= MAX_L1_OBJECT_BYTES` and `dst` is already a private regular file with
    /// identical bytes. Returns the net additional logical bytes added to L2 (`0` when reused or
    /// replacing an equal-or-larger regular file).
    pub(super) fn write_l2_atomic(
        &self,
        dst: &Path,
        id_bytes: &[u8],
        data: &[u8],
    ) -> std::io::Result<u64> {
        if !is_valid_object_id(id_bytes) {
            return Ok(0);
        }
        let Some(l2_dir) = self.l2_dir.as_deref() else {
            return Err(std::io::Error::new(
                std::io::ErrorKind::Unsupported,
                "L2 disk cache is disabled",
            ));
        };
        let Some(parent) = dst.parent() else {
            return Ok(0);
        };
        ensure_private_dir_within(l2_dir, parent)?;
        if l2_entry_matches_existing_bytes(dst, data) {
            return Ok(0);
        }
        let seq = TEMP_SEQ.fetch_add(1, Ordering::Relaxed);
        let tmp_name = format!(
            ".tmp.{}.{}.{}",
            std::process::id(),
            seq,
            hex::encode(id_bytes)
        );
        let tmp_path = parent.join(tmp_name);
        // Small (`<= MAX_L1_OBJECT_BYTES`) L2 entries are always hash- or protobuf-verified on
        // read and discarded as a cache miss if torn after power loss, so they skip `sync_all`
        // while keeping atomic temp-file + rename publication. Larger blobs (> 4 MiB) are served
        // directly from disk without full re-hashing on every read and still call `sync_all`.
        let sync = data.len() > MAX_L1_OBJECT_BYTES;
        let written = write_private(&tmp_path, data, sync).and_then(|()| {
            let prev_len = existing_regular_file_len(dst);
            fs::rename(&tmp_path, dst)?;
            Ok((data.len() as u64).saturating_sub(prev_len))
        });
        if written.is_err() {
            let _ = fs::remove_file(&tmp_path);
        }
        written
    }
}

/// Minimum age before an L2 cache hit refreshes the file's mtime, preventing metadata
/// write amplification on hot objects while preserving LRU recency ordering.
pub(super) const L2_MTIME_REFRESH_INTERVAL: Duration = Duration::from_secs(60);

pub(super) fn is_valid_object_id(id_bytes: &[u8]) -> bool {
    !id_bytes.is_empty() && id_bytes.len() <= MAX_OBJECT_ID_BYTES
}

pub(super) fn is_regular_file(path: &Path) -> bool {
    fs::metadata(path).map(|m| m.is_file()).unwrap_or(false)
}

pub(super) fn create_dir_all_private(path: &Path) -> std::io::Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(path)
    }
    #[cfg(not(unix))]
    {
        fs::create_dir_all(path)
    }
}

fn create_dir_single_private(path: &Path) -> std::io::Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        fs::DirBuilder::new().mode(0o700).create(path)
    }
    #[cfg(not(unix))]
    {
        fs::create_dir(path)
    }
}

pub(super) fn set_dir_private(path: &Path) -> std::io::Result<()> {
    // Strip any trailing slash so `O_NOFOLLOW` and `symlink_metadata` inspect the final
    // path component itself rather than resolving through a symlinked directory.
    let target: PathBuf = path.components().collect();
    let meta = fs::symlink_metadata(&target)?;
    if meta.file_type().is_symlink() || !meta.is_dir() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::PermissionDenied,
            format!(
                "{} must be a real directory (symlinks and non-directories are not allowed)",
                target.display()
            ),
        ));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
        if (meta.permissions().mode() & 0o777) == 0o700 {
            return Ok(());
        }
        let fd = fs::OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW)
            .open(&target)
            .map_err(|err| {
                if matches!(err.raw_os_error(), Some(libc::ELOOP | libc::ENOTDIR)) {
                    std::io::Error::new(
                        std::io::ErrorKind::PermissionDenied,
                        format!("{} must be a real directory: {err}", target.display()),
                    )
                } else {
                    err
                }
            })?;
        let fd_meta = fd.metadata()?;
        if !fd_meta.is_dir() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::PermissionDenied,
                format!("{} must be a real directory", target.display()),
            ));
        }
        if (fd_meta.permissions().mode() & 0o777) != 0o700 {
            fd.set_permissions(fs::Permissions::from_mode(0o700))?;
        }
    }
    Ok(())
}

pub(super) fn ensure_private_dir_within(root: &Path, dir: &Path) -> std::io::Result<()> {
    let root_norm: PathBuf = root.components().collect();
    let dir_norm: PathBuf = dir.components().collect();
    if let Ok(rel) = dir_norm.strip_prefix(&root_norm) {
        // Walk top-down from `root` so a symlink planted at any intermediate component is
        // rejected before creating subdirectories or modifying permissions through it.
        match fs::symlink_metadata(&root_norm) {
            Ok(_) => set_dir_private(&root_norm)?,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                create_dir_all_private(&root_norm)?;
                set_dir_private(&root_norm)?;
            }
            Err(err) => return Err(err),
        }
        let mut cur = root_norm;
        for comp in rel.components() {
            cur.push(comp);
            match fs::symlink_metadata(&cur) {
                Ok(_) => set_dir_private(&cur)?,
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                    match create_dir_single_private(&cur) {
                        Ok(()) => {}
                        Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {}
                        Err(e) => return Err(e),
                    }
                    set_dir_private(&cur)?;
                }
                Err(err) => return Err(err),
            }
        }
        return Ok(());
    }
    if let Ok(meta) = fs::symlink_metadata(&dir_norm)
        && (meta.file_type().is_symlink() || !meta.is_dir())
    {
        return Err(std::io::Error::new(
            std::io::ErrorKind::PermissionDenied,
            format!(
                "{} must be a real directory (symlinks and non-directories are not allowed)",
                dir_norm.display()
            ),
        ));
    }
    create_dir_all_private(&dir_norm)?;
    set_dir_private(&dir_norm)
}

pub(super) fn set_file_private(file: &fs::File) -> std::io::Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        file.set_permissions(fs::Permissions::from_mode(0o600))
    }
    #[cfg(not(unix))]
    {
        let _ = file;
        Ok(())
    }
}

/// Creates a new file exclusively and unconditionally enforces mode `0600` via `fchmod` on the
/// open file descriptor so restrictive or unusual process umasks cannot alter published modes.
pub(super) fn create_private_file_with_initial_mode(
    path: &Path,
    read: bool,
    initial_mode: u32,
) -> std::io::Result<fs::File> {
    let mut opts = fs::OpenOptions::new();
    opts.read(read).write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(initial_mode);
    }
    #[cfg(not(unix))]
    let _ = initial_mode;
    let file = opts.open(path)?;
    if let Err(err) = set_file_private(&file) {
        drop(file);
        let _ = fs::remove_file(path);
        return Err(err);
    }
    Ok(file)
}

pub(super) fn write_marker_private(path: &Path) -> std::io::Result<()> {
    match create_private_file_with_initial_mode(path, false, 0o600) {
        Ok(_) => Ok(()),
        Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => Ok(()),
        Err(err) => Err(err),
    }
}

/// Returns the logical byte length of `path` if it is an existing non-symlink regular file, or
/// `0` otherwise, so overwriting an existing L2 object does not double-count write volume.
pub(super) fn existing_regular_file_len(path: &Path) -> u64 {
    fs::symlink_metadata(path)
        .ok()
        .filter(|meta| !meta.file_type().is_symlink() && meta.is_file())
        .map(|meta| meta.len())
        .unwrap_or(0)
}

/// Opens `dst` for reading only if it is already a non-symlink regular file (mode `0600` on Unix)
/// of length `expected_len`. Returns `None` on any mismatch or I/O error so callers fall back to
/// an atomic rewrite.
fn open_existing_private_l2_file(dst: &Path, expected_len: u64) -> Option<fs::File> {
    let meta = fs::symlink_metadata(dst).ok()?;
    if meta.file_type().is_symlink() || !meta.is_file() || meta.len() != expected_len {
        return None;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        if (meta.permissions().mode() & 0o777) != 0o600 {
            return None;
        }
    }
    let mut opts = fs::OpenOptions::new();
    opts.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
    }
    let file = opts.open(dst).ok()?;
    let fd_meta = file.metadata().ok()?;
    if !fd_meta.is_file() || fd_meta.len() != expected_len {
        return None;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        if (fd_meta.permissions().mode() & 0o777) != 0o600 {
            return None;
        }
    }
    Some(file)
}

fn read_chunk_full(file: &mut fs::File, buf: &mut [u8]) -> std::io::Result<usize> {
    let mut filled = 0;
    while filled < buf.len() {
        match file.read(&mut buf[filled..]) {
            Ok(0) => break,
            Ok(n) => filled += n,
            Err(err) if err.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(err) => return Err(err),
        }
    }
    Ok(filled)
}

/// Returns `true` when `expected.len() <= MAX_L1_OBJECT_BYTES` and `dst` is already a private
/// non-symlink regular file (mode `0600` on Unix) whose on-disk bytes are identical to `expected`.
/// Larger objects always return `false` so re-inserts replace any unchecked same-length corruption.
pub(super) fn l2_entry_matches_existing_bytes(dst: &Path, expected: &[u8]) -> bool {
    if expected.len() > MAX_L1_OBJECT_BYTES {
        return false;
    }
    let Some(mut file) = open_existing_private_l2_file(dst, expected.len() as u64) else {
        return false;
    };
    let mut buf = [0u8; 8 * 1024];
    let mut offset = 0usize;
    loop {
        match file.read(&mut buf) {
            Ok(0) => return offset == expected.len(),
            Ok(n) => {
                let Some(end) = offset.checked_add(n) else {
                    return false;
                };
                if end > expected.len() || buf[..n] != expected[offset..end] {
                    return false;
                }
                offset = end;
            }
            Err(err) if err.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(_) => return false,
        }
    }
}

/// Returns `true` when `expected_len <= MAX_L1_OBJECT_BYTES` and `dst` is already a private
/// non-symlink regular file (mode `0600` on Unix) whose on-disk bytes are identical to `staged`.
/// Larger objects always return `false` so re-inserts replace any unchecked same-length corruption.
pub(super) fn l2_entry_matches_existing_file(
    dst: &Path,
    staged: &mut fs::File,
    expected_len: u64,
) -> bool {
    if expected_len > MAX_L1_OBJECT_BYTES as u64 {
        return false;
    }
    let Some(mut dst_file) = open_existing_private_l2_file(dst, expected_len) else {
        return false;
    };
    if staged.seek(SeekFrom::Start(0)).is_err() {
        return false;
    }
    let mut dst_buf = [0u8; 8 * 1024];
    let mut staged_buf = [0u8; 8 * 1024];
    let mut total = 0u64;
    loop {
        let Ok(n_dst) = read_chunk_full(&mut dst_file, &mut dst_buf) else {
            return false;
        };
        let Ok(n_staged) = read_chunk_full(staged, &mut staged_buf) else {
            return false;
        };
        if n_dst != n_staged || dst_buf[..n_dst] != staged_buf[..n_staged] {
            return false;
        }
        if n_dst == 0 {
            return total == expected_len;
        }
        let Some(next_total) = total.checked_add(n_dst as u64) else {
            return false;
        };
        if next_total > expected_len {
            return false;
        }
        total = next_total;
    }
}

pub(super) fn write_private(path: &Path, data: &[u8], sync: bool) -> std::io::Result<()> {
    let mut file = create_private_file_with_initial_mode(path, false, 0o600)?;
    file.write_all(data)?;
    if sync {
        file.sync_all()?;
    }
    Ok(())
}

pub(super) fn maybe_refresh_l2_mtime(file: &fs::File, path: &Path, meta: &fs::Metadata) {
    let now = SystemTime::now();
    let needs_refresh = match meta.modified() {
        Ok(mtime) => now
            .duration_since(mtime)
            .map(|age| age >= L2_MTIME_REFRESH_INTERVAL)
            .unwrap_or(false),
        Err(_) => true,
    };
    if !needs_refresh {
        return;
    }
    #[cfg(unix)]
    {
        let _ = path;
        let _ = file.set_modified(now);
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt;
        // `File::open` only requests `GENERIC_READ`, which lacks `FILE_WRITE_ATTRIBUTES` on
        // Windows; reopen with `FILE_WRITE_ATTRIBUTES` only when refreshing stale mtimes.
        const FILE_WRITE_ATTRIBUTES: u32 = 0x0100;
        let _ = file;
        if let Ok(attr_file) = fs::OpenOptions::new()
            .access_mode(FILE_WRITE_ATTRIBUTES)
            .open(path)
        {
            let _ = attr_file.set_modified(now);
        }
    }
    #[cfg(not(any(unix, windows)))]
    {
        let _ = (file, path);
    }
}

/// Returns `false` only when `id_bytes` is a 20-byte SHA-1 that differs from the Git blob hash
/// (`blob <len>\0<content>`) of `content`. jj-server derives `File` and `Symlink` ids this
/// way. Ids of other lengths are not checked.
pub(super) fn matches_git_blob_id(id_bytes: &[u8], content: &[u8]) -> bool {
    if id_bytes.len() != 20 {
        return true;
    }
    let mut hasher = Sha1::new();
    hasher.update(format!("blob {}\0", content.len()).as_bytes());
    hasher.update(content);
    hasher.finalize().as_slice() == id_bytes
}

/// Rejects payloads that the daemon must never serve or store: empty payloads other than the
/// empty blob, invalid or NUL-containing symlinks, undecodable protobufs, commits missing
/// `change_id` or a valid odd-length `root_tree_id` or whose `commit_id` mismatches `id_bytes`,
/// trees missing or mismatching `tree_id` or carrying a `next_page_token`, `View` snapshots with
/// empty `head_ids`, and `Operation` records with an empty `view_id`.
pub(super) fn l2_payload_is_valid(kind: ObjectKind, id_bytes: &[u8], bytes: &[u8]) -> bool {
    if bytes.is_empty() {
        return matches!(kind, ObjectKind::File | ObjectKind::Symlink)
            && matches_git_blob_id(id_bytes, bytes);
    }
    match kind {
        ObjectKind::File => matches_git_blob_id(id_bytes, bytes),
        ObjectKind::Symlink => {
            !bytes.contains(&0)
                && std::str::from_utf8(bytes).is_ok()
                && matches_git_blob_id(id_bytes, bytes)
        }
        ObjectKind::Commit => Commit::decode(bytes)
            .map(|commit| {
                (commit.commit_id.is_empty() || commit.commit_id == id_bytes)
                    && !commit.change_id.is_empty()
                    && commit.root_tree_id.len() % 2 == 1
                    && commit.root_tree_id.iter().all(|t| !t.is_empty())
            })
            .unwrap_or(false),
        ObjectKind::Tree => ReadTreeResponse::decode(bytes)
            .map(|tree| {
                !tree.tree_id.is_empty()
                    && tree.tree_id == id_bytes
                    && tree.next_page_token.is_empty()
            })
            .unwrap_or(false),
        ObjectKind::View => View::decode(bytes)
            .map(|view| !view.head_ids.is_empty())
            .unwrap_or(false),
        ObjectKind::Operation => Operation::decode(bytes)
            .map(|op| !op.view_id.is_empty())
            .unwrap_or(false),
    }
}

pub(super) fn discard_invalid_l2_entry(path: &Path) {
    tracing::warn!("discarding invalid L2 cache entry {}", path.display());
    let _ = fs::remove_file(path);
}

pub(super) async fn discard_invalid_l2_entry_async(path: PathBuf) {
    let _ = tokio::task::spawn_blocking(move || discard_invalid_l2_entry(&path)).await;
}

pub(super) fn sharded_hex_parts(id_bytes: &[u8]) -> (String, String, String) {
    let hex_id = hex::encode(id_bytes);
    let (p1, p2) = if hex_id.len() >= 4 {
        (hex_id[0..2].to_string(), hex_id[2..4].to_string())
    } else {
        ("00".to_string(), "00".to_string())
    };
    (p1, p2, hex_id)
}

pub(super) fn stream_bytes_range(
    bytes: Bytes,
    offset: u64,
    max_bytes: u64,
) -> mpsc::Receiver<Result<Vec<u8>, std::io::Error>> {
    let total = bytes.len();
    let start = usize::try_from(offset).unwrap_or(total).min(total);
    let end = if max_bytes == 0 {
        total
    } else {
        start
            .saturating_add(usize::try_from(max_bytes).unwrap_or(usize::MAX))
            .min(total)
    };
    if start >= end {
        let (_tx, rx) = mpsc::channel(1);
        return rx;
    }
    // Copy sub-slices so small range frames never pin a larger backing `Bytes` allocation.
    let slice = if start > 0 || end < total {
        Bytes::copy_from_slice(&bytes[start..end])
    } else {
        bytes
    };
    let (tx, rx) = mpsc::channel(CACHE_STREAM_CHANNEL_CAPACITY);
    tokio::spawn(async move {
        for chunk in slice.chunks(CACHE_STREAM_CHUNK_BYTES) {
            if tx.send(Ok(chunk.to_vec())).await.is_err() {
                break;
            }
        }
    });
    rx
}
