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

//! Two-tier (L1 byte-bounded memory LRU + optional L2 local disk CAS) immutable object cache
//! with `(upstream_url, namespace_id, caller_isolation_key)` scoping and singleflight.
//!
//! # Authority and Crash-Safety Ordering
//! When L2 is enabled, shared `Tree`/`Symlink`/`File` (`objects/<upstream_hex>/...`) and scoped
//! `Commit`/`View`/`Operation` (`scopes/<namespace_hex>/<scope_hex>/...`) validate before
//! caching, skip rewrites only for `<= MAX_L1_OBJECT_BYTES` entries with matching bytes, write
//! to a unique temp file (`fchmod(0600)`), and rename (`sync_all` on `> MAX_L1_OBJECT_BYTES` /
//! staged blobs not re-hashed on read). Auth markers (`0600` under `0700` dirs) write only when
//! L2 holds an entry; [`TwoTierCache::new_ram_only`] does zero disk I/O. Reads discard invalid
//! or empty L2 entries.
//!
//! # Concurrency and Merge Invariants
//! `Commit`/`View`/`Operation` are scope-partitioned (`WriteCommit` skips write-through so
//! `ReadCommit` caches authoritative commits). Misses coalesce via [`SingleflightGuard`]. Locks
//! follow `scope_io_lock -> l1 -> authorized -> pending_purges` (`scope_io_lock` is
//! non-re-entrant); `purge_namespace` bumps `purge_epoch` under `scope_io_lock.write()`. L2 LRU
//! eviction never holds L1/`authorized` across disk I/O (no-op in RAM-only mode); async helpers
//! offload blocking disk I/O.
//!
//! # Cross-Process and RPC Boundaries
//! File blobs up to [`MAX_L1_OBJECT_BYTES`] (`4 MiB`) stay in L1 RAM as zero-copy [`Bytes`]
//! and are SHA-1 verified on every L2 read. Larger blobs spool through `<cache_dir>/staging`
//! up to `max_l2_object_bytes` (or stream pass-through in RAM-only mode) and serve in 64 KiB
//! chunks via `read_cached_file_range`.

use std::collections::{HashMap, HashSet};
use std::ffi::OsString;
use std::fmt;
use std::future::Future;
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use bytes::Bytes;
use lru::LruCache;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::sync::{Notify, watch};

mod eviction;
mod l1;
mod l2;
mod spool;
#[cfg(test)]
mod tests;

pub use eviction::{EvictionStats, PendingPurgeGuard};
pub(crate) use l1::clone_status;
pub use spool::BlobSpooler;

use eviction::{cleanup_stale_staging_files, prune_legacy_flat_scope_dirs};
use l1::{
    AuthKey, ByteBoundedLru, Flight, FlightOutcome, InflightKey, InflightMap,
    MAX_AUTHORIZED_CACHE_ENTRIES, SingleflightGuard,
};
use l2::{create_dir_all_private, ensure_private_dir_within, is_valid_object_id, set_dir_private};

/// Maximum single-object payload promoted into L1 RAM (`4 MiB`). Larger blobs live in L2 disk CAS.
pub const MAX_L1_OBJECT_BYTES: usize = 4 * 1024 * 1024;

/// Default maximum single-object payload spooled into L2 disk CAS (`512 MiB`). Larger blobs
/// stream directly between client and upstream without caching.
pub const DEFAULT_MAX_L2_OBJECT_BYTES: u64 = 512 * 1024 * 1024;

/// Computes the effective per-object L2 size cap for a configured `max_disk_cache_bytes` quota.
///
/// When `max_disk_cache_bytes == 0` (automatic L2 eviction disabled), keeps
/// [`DEFAULT_MAX_L2_OBJECT_BYTES`]. Otherwise caps single objects at the 85% eviction low
/// watermark so spooling one oversized blob cannot trigger a sweep that wipes older warm entries
/// and then evicts the blob itself.
pub fn effective_max_l2_object_bytes(max_disk_cache_bytes: u64) -> u64 {
    if max_disk_cache_bytes == 0 {
        DEFAULT_MAX_L2_OBJECT_BYTES
    } else {
        DEFAULT_MAX_L2_OBJECT_BYTES.min(eviction::l2_low_watermark_bytes(max_disk_cache_bytes))
    }
}

/// Streaming frame size (`64 KiB`) when serving `ReadFile` hits from L1/L2 cache.
pub const CACHE_STREAM_CHUNK_BYTES: usize = 64 * 1024;

/// Bounded per-stream channel depth (`8 * 64 KiB = 512 KiB` max buffered chunks).
const CACHE_STREAM_CHANNEL_CAPACITY: usize = 8;

const MAX_OBJECT_ID_BYTES: usize = 64;

/// Process-wide sequence counter for L2 staging temp files so multiple [`TwoTierCache`]
/// instances in the same process never collide on `.tmp.<pid>.<seq>.<hex_id>`.
static TEMP_SEQ: AtomicU64 = AtomicU64::new(1);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ObjectKind {
    Commit,
    Tree,
    Symlink,
    File,
    View,
    Operation,
}

impl ObjectKind {
    pub fn dir_name(self) -> &'static str {
        match self {
            Self::Commit => "commits",
            Self::Tree => "trees",
            Self::Symlink => "symlinks",
            Self::File => "blobs",
            Self::View => "views",
            Self::Operation => "ops",
        }
    }

    pub fn from_dir_name(name: &str) -> Option<Self> {
        match name {
            "commits" => Some(Self::Commit),
            "trees" => Some(Self::Tree),
            "symlinks" => Some(Self::Symlink),
            "blobs" => Some(Self::File),
            "views" => Some(Self::View),
            "ops" => Some(Self::Operation),
            _ => None,
        }
    }

    /// Returns `true` for kinds stored under `scopes/<namespace_hex>/<scope_hex>/...` and keyed
    /// by scope in L1 rather than shared across scopes under `objects/<upstream_hex>/...`.
    ///
    /// `Commit` payloads include unhashed per-project metadata (`predecessors` and
    /// `external_ids`), while `View` and `Operation` are repository-scoped.
    pub fn is_scoped(self) -> bool {
        matches!(self, Self::Commit | Self::View | Self::Operation)
    }
}

/// Errors returned by [`TwoTierCache::read_cached_file_range`].
#[derive(Debug)]
pub enum CacheRangeError {
    OffsetOutOfRange { offset: u64, total_len: u64 },
    Io(std::io::Error),
}

impl fmt::Display for CacheRangeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::OffsetOutOfRange { offset, total_len } => {
                write!(f, "offset {offset} exceeds file length {total_len}")
            }
            Self::Io(err) => write!(f, "cache I/O error: {err}"),
        }
    }
}

impl std::error::Error for CacheRangeError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::OffsetOutOfRange { .. } => None,
            Self::Io(err) => Some(err),
        }
    }
}

impl From<std::io::Error> for CacheRangeError {
    fn from(err: std::io::Error) -> Self {
        Self::Io(err)
    }
}

pub(crate) fn normalize_cache_upstream_url(upstream_url: &str) -> String {
    crate::upstream::normalize_origin(upstream_url).unwrap_or_else(|_| {
        upstream_url
            .trim()
            .trim_end_matches('/')
            .to_ascii_lowercase()
    })
}

pub(crate) fn is_valid_id(id_bytes: &[u8]) -> bool {
    is_valid_object_id(id_bytes)
}

fn namespace_scope_hex(normalized_url: &str, namespace_id: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update((normalized_url.len() as u64).to_be_bytes());
    hasher.update(normalized_url.as_bytes());
    hasher.update((namespace_id.len() as u64).to_be_bytes());
    hasher.update(namespace_id.as_bytes());
    hex::encode(hasher.finalize())
}

/// Logical `(upstream_url, namespace_id, caller_isolation_key)` isolation boundary
/// for cached lookups.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct CacheScope {
    upstream_url: String,
    namespace_id: String,
    /// Partition for `(upstream_url, namespace_id)` independent of caller credentials, so
    /// purging a deleted repository clears all credential variants on disk and in memory.
    namespace_hex: String,
    scope_hex: String,
    /// Partition of the shared CAS for `upstream_url`, so bytes cached for one server are
    /// never served to scopes of another server.
    upstream_hex: String,
}

impl CacheScope {
    pub fn new(upstream_url: impl AsRef<str>, namespace_id: impl AsRef<str>) -> Self {
        Self::new_with_auth(upstream_url, namespace_id, None)
    }

    pub fn new_with_auth(
        upstream_url: impl AsRef<str>,
        namespace_id: impl AsRef<str>,
        auth_header: Option<&str>,
    ) -> Self {
        let auth_fingerprint = fingerprint_auth_header(auth_header);
        Self::from_caller_digest(upstream_url, namespace_id, auth_fingerprint)
    }

    /// Builds a [`CacheScope`] isolated by a server-verified stable caller key (64-char
    /// lowercase hex SHA-256 from `x-jj-server-caller-key`), domain-separated from raw
    /// `Authorization`-header fingerprints so rotating OIDC / Kubernetes tokens for the same
    /// verified principal share warm L1/L2 entries and authorization markers.
    pub fn new_with_verified_caller(
        upstream_url: impl AsRef<str>,
        namespace_id: impl AsRef<str>,
        verified_caller_key_hex: &str,
    ) -> Self {
        let mut hasher = Sha256::new();
        hasher.update(b"verified-caller-v1:");
        hasher.update(verified_caller_key_hex.as_bytes());
        let caller_digest: [u8; 32] = hasher.finalize().into();
        Self::from_caller_digest(upstream_url, namespace_id, caller_digest)
    }

    fn from_caller_digest(
        upstream_url: impl AsRef<str>,
        namespace_id: impl AsRef<str>,
        caller_digest: [u8; 32],
    ) -> Self {
        let normalized_url = normalize_cache_upstream_url(upstream_url.as_ref());
        let namespace = namespace_id.as_ref().to_string();
        let namespace_hex = namespace_scope_hex(&normalized_url, &namespace);

        let mut scope_hasher = Sha256::new();
        scope_hasher.update((normalized_url.len() as u64).to_be_bytes());
        scope_hasher.update(normalized_url.as_bytes());
        scope_hasher.update((namespace.len() as u64).to_be_bytes());
        scope_hasher.update(namespace.as_bytes());
        scope_hasher.update(caller_digest);
        let scope_hex = hex::encode(scope_hasher.finalize());
        let upstream_hex = hex::encode(sha256_bytes(normalized_url.as_bytes()));
        Self {
            upstream_url: normalized_url,
            namespace_id: namespace,
            namespace_hex,
            scope_hex,
            upstream_hex,
        }
    }

    pub fn upstream_url(&self) -> &str {
        &self.upstream_url
    }

    pub fn namespace_id(&self) -> &str {
        &self.namespace_id
    }

    pub fn namespace_hex(&self) -> &str {
        &self.namespace_hex
    }

    pub fn namespace_hex_for(upstream_url: &str, namespace_id: &str) -> String {
        let normalized_url = normalize_cache_upstream_url(upstream_url);
        namespace_scope_hex(&normalized_url, namespace_id)
    }

    pub fn scope_hex(&self) -> &str {
        &self.scope_hex
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct CacheStatsSnapshot {
    pub l1_hits: u64,
    pub l2_hits: u64,
    pub misses: u64,
    pub singleflight_coalesced: u64,
    pub write_through_objects: u64,
    pub upstream_rpcs: u64,
    pub l1_bytes: usize,
    pub l1_entries: usize,
    pub l2_write_errors: u64,
    #[serde(default)]
    pub l2_evicted_objects: u64,
    #[serde(default)]
    pub l2_evicted_bytes: u64,
}

impl CacheStatsSnapshot {
    pub fn hit_ratio(&self) -> f64 {
        let hits = self.l1_hits.saturating_add(self.l2_hits);
        let total = hits.saturating_add(self.misses);
        if total == 0 {
            0.0
        } else {
            (hits as f64) / (total as f64)
        }
    }
}

struct CacheInner {
    /// Optional L2 disk cache root. `None` runs in true RAM-only mode (zero disk directory
    /// creation, zero L2/staging/scope-marker file I/O, and no background L2 eviction).
    l2_dir: Option<PathBuf>,
    max_l2_object_bytes: u64,
    // Coordinates L2/L1 writes, promotions, and auth-marker checks (`read`) against background
    // orphan auth-marker pruning, empty-directory pruning, and `purge_namespace` (`write`).
    // Lock order: `scope_io_lock` -> `l1` -> `authorized` -> `pending_purges` (`inflight` is
    // never nested with these, `l1`/`authorized`/`pending_purges` are never nested with each
    // other, and `scope_io_lock` is non-re-entrant: `*_locked` helpers rely on the caller's guard).
    // `purge_namespace` acquires `scope_io_lock.write()` and bumps `purge_epoch` so L2 promotions,
    // disk writes, and in-flight RPC write-backs cannot resurrect purged namespace state or race
    // with `remove_dir_all`.
    scope_io_lock: std::sync::RwLock<()>,
    purge_epoch: AtomicU64,
    pending_purges: Mutex<HashMap<String, usize>>,
    /// Names of `<cache_dir>/staging/.trash.<pid>.<seq>` directories currently being staged or
    /// unlinked by same-process `purge_namespace_blocking` calls so concurrent
    /// `sweep_and_measure_staging_dir` sweeps never race with them. Leaf mutex (never nested with
    /// `l1`/`authorized`/`pending_purges`).
    pub(super) active_trash_dirs: Mutex<HashSet<OsString>>,
    l1: Mutex<ByteBoundedLru>,
    /// Tracks scopes authorized for shared CAS entries in disk-backed mode (`uses_l1_coupled_auth`
    /// false; unused in RAM-only / L2-disabled mode, where authorizations live on L1 entries). The
    /// boolean value records whether an on-disk scope marker has been persisted in L2.
    authorized: Mutex<LruCache<AuthKey, bool>>,
    inflight: InflightMap,
    l1_hits: AtomicU64,
    l2_hits: AtomicU64,
    misses: AtomicU64,
    singleflight_coalesced: AtomicU64,
    write_through_objects: AtomicU64,
    upstream_rpcs: AtomicU64,
    l2_write_errors: AtomicU64,
    l2_evicted_objects: AtomicU64,
    l2_evicted_bytes: AtomicU64,
    l2_bytes_written_since_sweep: AtomicU64,
    l2_sweep_trigger_bytes: AtomicU64,
    l2_eviction_notify: Notify,
    started_at: Instant,
    last_activity_elapsed_ms: AtomicU64,
}

#[derive(Clone)]
pub struct TwoTierCache {
    inner: Arc<CacheInner>,
}

pub(crate) fn fingerprint_auth_header(auth_header: Option<&str>) -> [u8; 32] {
    match auth_header.map(str::trim).filter(|s| !s.is_empty()) {
        Some(trimmed) => {
            // Match `server/src/auth/bearer.rs`: split strictly on ASCII space `' '` and normalize
            // scheme casing and extra spaces only for the `Bearer` scheme so rejected headers
            // such as `"Bearer\t<token>"` never collide with `"Bearer <token>"`.
            let normalized = match trimmed.split_once(' ') {
                Some((scheme, creds)) if scheme.eq_ignore_ascii_case("bearer") => {
                    format!("bearer {}", creds.trim_start_matches(' '))
                }
                _ => trimmed.to_string(),
            };
            let mut hasher = Sha256::new();
            hasher.update(b"auth:");
            hasher.update(normalized.as_bytes());
            hasher.finalize().into()
        }
        None => sha256_bytes(b"unauthenticated"),
    }
}

/// SHA-256 digest used to derive collision-resistant 256-bit [`CacheScope`] directory keys.
fn sha256_bytes(input: &[u8]) -> [u8; 32] {
    Sha256::digest(input).into()
}

impl TwoTierCache {
    pub fn new(cache_dir: PathBuf, memory_cache_bytes: usize) -> std::io::Result<Self> {
        Self::new_with_l2_object_cap(cache_dir, memory_cache_bytes, DEFAULT_MAX_L2_OBJECT_BYTES)
    }

    /// Creates a true RAM-only cache with L1 memory caching enabled and the L2 disk CAS disabled.
    ///
    /// Performs no filesystem I/O: never creates cache directories, never reads or writes L2
    /// object, staging, or scope-marker files, and never spawns background L2 eviction tasks.
    pub fn new_ram_only(memory_cache_bytes: usize) -> Self {
        Self {
            inner: Arc::new(CacheInner::new(None, memory_cache_bytes, 0)),
        }
    }

    pub fn new_with_l2_object_cap(
        cache_dir: PathBuf,
        memory_cache_bytes: usize,
        max_l2_object_bytes: u64,
    ) -> std::io::Result<Self> {
        create_dir_all_private(&cache_dir)?;
        set_dir_private(&cache_dir)?;
        let objects_dir = cache_dir.join("objects");
        let scopes_dir = cache_dir.join("scopes");
        let staging_dir = cache_dir.join("staging");
        ensure_private_dir_within(&cache_dir, &objects_dir)?;
        ensure_private_dir_within(&cache_dir, &scopes_dir)?;
        prune_legacy_flat_scope_dirs(&scopes_dir);
        ensure_private_dir_within(&cache_dir, &staging_dir)?;
        cleanup_stale_staging_files(&staging_dir);
        Ok(Self {
            inner: Arc::new(CacheInner::new(
                Some(cache_dir),
                memory_cache_bytes,
                max_l2_object_bytes,
            )),
        })
    }

    /// Returns `true` when this cache runs in true RAM-only mode with L2 disk CAS disabled.
    pub fn is_ram_only(&self) -> bool {
        self.inner.l2_dir.is_none()
    }

    pub fn purge_epoch(&self) -> u64 {
        self.inner.purge_epoch.load(Ordering::Acquire)
    }

    pub fn is_pending_purge_hex(&self, namespace_hex: &str) -> bool {
        self.inner.is_pending_purge(namespace_hex)
    }

    pub fn cache_dir(&self) -> Option<&Path> {
        self.inner.l2_dir.as_deref()
    }

    pub fn staging_dir(&self) -> Option<PathBuf> {
        self.inner.l2_dir.as_deref().map(|dir| dir.join("staging"))
    }

    pub fn max_l1_object_bytes(&self) -> usize {
        self.inner.effective_l1_object_cap()
    }

    pub fn max_l2_object_bytes(&self) -> u64 {
        self.inner.effective_l2_object_cap()
    }

    pub fn touch_activity(&self) {
        self.inner.touch_activity();
    }

    pub fn idle_millis(&self) -> u64 {
        self.inner.idle_millis()
    }

    pub fn record_upstream_rpc(&self) {
        self.inner.upstream_rpcs.fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_miss(&self) {
        self.inner.misses.fetch_add(1, Ordering::Relaxed);
    }

    /// Creates a streaming blob spooler for a cold full `ReadFile`: tees into RAM up to
    /// [`MAX_L1_OBJECT_BYTES`] (populating L1 even when L2 is disabled or capped below `4 MiB`),
    /// spills larger payloads to a staging file under `<cache_dir>/staging` up to
    /// `max_l2_object_bytes`, and disables spooling once neither tier can cache the blob.
    pub fn new_read_blob_spooler(&self) -> BlobSpooler {
        BlobSpooler::for_read(Arc::clone(&self.inner))
    }

    /// Creates a streaming blob spooler for `WriteFileStream`: when L2 disk CAS is enabled,
    /// spools chunks directly to a disk staging file under `<cache_dir>/staging` (with optional
    /// incremental SHA-1 hashing when `declared_total_size` is known) up to
    /// `max_l2_object_bytes` without buffering in RAM. When L2 is disabled or capped at `0`,
    /// buffers blobs up to `min(l1_budget, MAX_L1_OBJECT_BYTES)` in RAM for L1 write-through
    /// and disables spooling above that limit with zero disk I/O.
    pub fn new_write_blob_spooler(&self, declared_total_size: Option<u64>) -> BlobSpooler {
        BlobSpooler::for_write(Arc::clone(&self.inner), declared_total_size)
    }

    pub fn stats(&self) -> CacheStatsSnapshot {
        let l1 = self.inner.l1.lock().unwrap_or_else(|e| e.into_inner());
        CacheStatsSnapshot {
            l1_hits: self.inner.l1_hits.load(Ordering::Relaxed),
            l2_hits: self.inner.l2_hits.load(Ordering::Relaxed),
            misses: self.inner.misses.load(Ordering::Relaxed),
            singleflight_coalesced: self.inner.singleflight_coalesced.load(Ordering::Relaxed),
            write_through_objects: self.inner.write_through_objects.load(Ordering::Relaxed),
            upstream_rpcs: self.inner.upstream_rpcs.load(Ordering::Relaxed),
            l1_bytes: l1.current_bytes,
            l1_entries: l1.map.len(),
            l2_write_errors: self.inner.l2_write_errors.load(Ordering::Relaxed),
            l2_evicted_objects: self.inner.l2_evicted_objects.load(Ordering::Relaxed),
            l2_evicted_bytes: self.inner.l2_evicted_bytes.load(Ordering::Relaxed),
        }
    }

    pub fn object_path(
        &self,
        scope: &CacheScope,
        kind: ObjectKind,
        id_bytes: &[u8],
    ) -> Option<PathBuf> {
        self.inner.object_path(scope, kind, id_bytes)
    }

    /// Records that `scope` is authorized to read `(kind, id_bytes)` from the shared CAS,
    /// persisting a lightweight marker on disk when L2 disk caching is enabled so warm L2 hits
    /// survive daemon restarts.
    pub fn authorize_scope(&self, scope: &CacheScope, kind: ObjectKind, id_bytes: &[u8]) {
        self.inner.authorize_scope(scope, kind, id_bytes);
    }

    pub fn is_authorized(&self, scope: &CacheScope, kind: ObjectKind, id_bytes: &[u8]) -> bool {
        self.inner.is_authorized(scope, kind, id_bytes)
    }

    /// Returns the byte length of `file_id` if already cached and authorized for `scope`
    /// without mutating hit/miss statistics.
    pub fn blob_size(&self, scope: &CacheScope, file_id: &[u8]) -> Option<u64> {
        self.inner.blob_size(scope, file_id)
    }

    /// Returns cached, authorized byte lengths for each `file_id` in `ids` inside a single
    /// blocking task (or inline in RAM-only mode) without mutating hit/miss statistics.
    pub async fn blob_sizes_async(&self, scope: CacheScope, ids: Vec<Vec<u8>>) -> Vec<Option<u64>> {
        if ids.is_empty() {
            return Vec::new();
        }
        if self.inner.uses_l1_coupled_auth() {
            return ids
                .iter()
                .map(|id| self.inner.blob_size(&scope, id))
                .collect();
        }
        let len = ids.len();
        let inner = Arc::clone(&self.inner);
        match tokio::task::spawn_blocking(move || {
            ids.iter()
                .map(|id| inner.blob_size(&scope, id))
                .collect::<Vec<_>>()
        })
        .await
        {
            Ok(sizes) => sizes,
            Err(err) => {
                tracing::warn!("cache blob_sizes_async task failed: {err}");
                vec![None; len]
            }
        }
    }

    /// Validates `payload` and writes it through to L2 and L1, reusing an existing private `0600`
    /// L2 file only for `<= MAX_L1_OBJECT_BYTES` payloads whose on-disk bytes already match
    /// (atomically replacing larger, differing, or non-`0600` files) and updating L1 (evicting any
    /// stale L1 entry if `payload` exceeds the L1 budget).
    ///
    /// Use this for authoritative server responses and strictly content-addressed immutable
    /// objects (`File`, `Symlink`, `Tree`, `View`, `Operation`) whose id uniquely determines the
    /// payload bytes. Do not write-through `Commit` payloads on `WriteCommit`, because
    /// `predecessors` and `external_ids` are excluded from `commit_id` under first-writer-wins
    /// server semantics.
    pub fn put_write_through(
        &self,
        scope: &CacheScope,
        kind: ObjectKind,
        id_bytes: &[u8],
        payload: Bytes,
    ) {
        self.inner
            .put_write_through_inner(scope, kind, id_bytes, &payload, None);
    }

    /// Async wrapper around [`Self::put_write_through`] that runs blocking disk I/O inside a
    /// single `spawn_blocking` task, returning `true` if the payload was stored in L1 or L2.
    pub async fn put_write_through_async(
        &self,
        scope: CacheScope,
        kind: ObjectKind,
        id_bytes: Vec<u8>,
        payload: Bytes,
    ) -> bool {
        self.put_write_through_if_epoch_async(scope, kind, id_bytes, payload, None)
            .await
    }

    /// Like [`Self::put_write_through_async`], skipping all cache writes if `purge_epoch`
    /// advanced since `expected_epoch`.
    pub async fn put_write_through_if_epoch_async(
        &self,
        scope: CacheScope,
        kind: ObjectKind,
        id_bytes: Vec<u8>,
        payload: Bytes,
        expected_epoch: Option<u64>,
    ) -> bool {
        self.touch_activity();
        if !is_valid_object_id(&id_bytes) {
            return false;
        }
        let inner = Arc::clone(&self.inner);
        match tokio::task::spawn_blocking(move || {
            inner.put_write_through_inner(&scope, kind, &id_bytes, &payload, expected_epoch)
        })
        .await
        {
            Ok(inserted) => inserted,
            Err(err) => {
                tracing::warn!("cache write-through task failed: {err}");
                false
            }
        }
    }

    /// Persists an upstream-fetched payload into L2/L1 (without incrementing
    /// `write_through_objects`), skipping all writes if `purge_epoch` advanced since
    /// `expected_epoch`.
    pub async fn put_fetched_if_epoch_async(
        &self,
        scope: CacheScope,
        kind: ObjectKind,
        id_bytes: Vec<u8>,
        payload: Bytes,
        expected_epoch: Option<u64>,
    ) {
        self.touch_activity();
        if !is_valid_object_id(&id_bytes) {
            return;
        }
        let inner = Arc::clone(&self.inner);
        if let Err(err) = tokio::task::spawn_blocking(move || {
            inner.insert_verified_with_epoch(&scope, kind, &id_bytes, &payload, expected_epoch);
        })
        .await
        {
            tracing::warn!("cache fetched write task failed: {err}");
        }
    }

    pub fn lookup_cached(
        &self,
        scope: &CacheScope,
        kind: ObjectKind,
        id_bytes: &[u8],
    ) -> Option<Bytes> {
        self.inner.lookup_cached(scope, kind, id_bytes)
    }

    /// Joins the in-flight fetch for `key`, or registers the caller as its leader. The lookup
    /// and the registration happen under one lock, so exactly one caller leads each fetch.
    fn join_flight(&self, key: &InflightKey) -> Flight<'_> {
        let mut map = self
            .inner
            .inflight
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if let Some(existing) = map.get(key) {
            return Flight::Waiter(existing.clone());
        }
        let (result, receiver) = watch::channel(None);
        map.insert(key.clone(), receiver);
        Flight::Leader(SingleflightGuard {
            inflight: &self.inner.inflight,
            key: Some(key.clone()),
            result,
        })
    }

    async fn lookup_cached_async(
        &self,
        scope: &CacheScope,
        kind: ObjectKind,
        id_bytes: &[u8],
    ) -> Result<Option<Bytes>, tonic::Status> {
        if !is_valid_object_id(id_bytes) {
            return Ok(None);
        }
        if let Some(hit) = self
            .inner
            .lookup_l1_if_authorized_in_memory(scope, kind, id_bytes)
        {
            return Ok(Some(hit));
        }
        if self.inner.uses_l1_coupled_auth() {
            return Ok(None);
        }
        let inner = Arc::clone(&self.inner);
        let scope_cloned = scope.clone();
        let id_vec = id_bytes.to_vec();
        tokio::task::spawn_blocking(move || inner.lookup_cached(&scope_cloned, kind, &id_vec))
            .await
            .map_err(|err| tonic::Status::internal(format!("cache lookup task failed: {err}")))
    }

    /// Looks up `(scope, kind, id_bytes)` in L1/L2 or coalesces a cold upstream fetch behind
    /// singleflight. Callers whose [`CacheScope`] is shared across rotating credentials (via
    /// [`CacheScope::new_with_verified_caller`]) should use [`Self::get_or_fetch_with_auth`] with
    /// the per-request credential fingerprint so `UNAUTHENTICATED` errors coalesce only across
    /// identical credentials while allowing sibling rotated credentials to retry upstream.
    pub async fn get_or_fetch<F, Fut>(
        &self,
        scope: &CacheScope,
        kind: ObjectKind,
        id_bytes: &[u8],
        fetch_fn: F,
    ) -> Result<Bytes, tonic::Status>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<Bytes, tonic::Status>>,
    {
        self.get_or_fetch_with_auth(
            scope,
            sha256_bytes(scope.scope_hex.as_bytes()),
            kind,
            id_bytes,
            fetch_fn,
        )
        .await
    }

    pub async fn get_or_fetch_with_auth<F, Fut>(
        &self,
        scope: &CacheScope,
        auth_fingerprint: [u8; 32],
        kind: ObjectKind,
        id_bytes: &[u8],
        fetch_fn: F,
    ) -> Result<Bytes, tonic::Status>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<Bytes, tonic::Status>>,
    {
        self.touch_activity();
        if !is_valid_object_id(id_bytes) {
            return Err(tonic::Status::invalid_argument(format!(
                "object id length {} must be between 1 and {MAX_OBJECT_ID_BYTES} bytes",
                id_bytes.len()
            )));
        }
        if let Some(hit) = self.lookup_cached_async(scope, kind, id_bytes).await? {
            return Ok(hit);
        }

        let (guard, epoch) = loop {
            let epoch = self.purge_epoch();
            let inflight_key = (epoch, scope.scope_hex.clone(), kind, id_bytes.to_vec());
            let mut waiter = match self.join_flight(&inflight_key) {
                Flight::Leader(guard) => break (guard, epoch),
                Flight::Waiter(receiver) => receiver,
            };
            self.inner
                .singleflight_coalesced
                .fetch_add(1, Ordering::Relaxed);
            match waiter.wait_for(Option::is_some).await.map(|v| (*v).clone()) {
                Ok(Some(FlightOutcome::Ok(fetched))) => return Ok(fetched),
                Ok(Some(FlightOutcome::Err(err))) => return Err(clone_status(&err)),
                Ok(Some(FlightOutcome::Unauthenticated {
                    status,
                    auth_fingerprint: failed_fingerprint,
                })) if failed_fingerprint == auth_fingerprint => {
                    return Err(clone_status(&status));
                }
                Ok(Some(FlightOutcome::Unauthenticated { .. })) => {
                    // Leader failed with `UNAUTHENTICATED` using a different credential (for
                    // example, an expired rotated token mapping to the same verified caller key).
                    // Retry so this waiter can promote and verify upstream with its own token.
                }
                _ => {
                    // The leader was dropped or cancelled before publishing an outcome; retry,
                    // leading with this caller's own request if nobody else has taken over.
                }
            }
        };
        // A fetch that completed between the lookup above and `join_flight` already filled
        // the cache.
        match self.lookup_cached_async(scope, kind, id_bytes).await {
            Ok(Some(hit)) => {
                guard.publish(&hit);
                return Ok(hit);
            }
            Ok(None) => {}
            Err(err) => {
                guard.publish_err(&err);
                return Err(err);
            }
        }

        self.inner.misses.fetch_add(1, Ordering::Relaxed);
        let fetched = match fetch_fn().await {
            Ok(fetched) => fetched,
            Err(err) => {
                if err.code() == tonic::Code::Unauthenticated {
                    // Coalesce `UNAUTHENTICATED` across waiters sharing the exact same credential
                    // fingerprint while allowing waiters with a different credential (e.g. a
                    // newly rotated valid token mapping to the same verified caller key) to retry.
                    guard.publish_unauthenticated(&err, auth_fingerprint);
                } else {
                    guard.publish_err(&err);
                }
                return Err(err);
            }
        };
        let inner = Arc::clone(&self.inner);
        let scope_cloned = scope.clone();
        let id_vec = id_bytes.to_vec();
        let payload_cloned = fetched.clone();
        if let Err(err) = tokio::task::spawn_blocking(move || {
            inner.insert_verified_with_epoch(
                &scope_cloned,
                kind,
                &id_vec,
                &payload_cloned,
                Some(epoch),
            );
        })
        .await
        {
            tracing::warn!("cache write task failed: {err}");
        }
        guard.publish(&fetched);
        Ok(fetched)
    }
}

impl CacheInner {
    fn new(l2_dir: Option<PathBuf>, memory_cache_bytes: usize, max_l2_object_bytes: u64) -> Self {
        let effective_cap = if l2_dir.is_some() {
            max_l2_object_bytes
        } else {
            0
        };
        // Construct lazily via `unbounded()` + `resize()` so RAM-only mode (which stores scope
        // authorizations on L1 entries instead of here) allocates 0 bytes for `authorized`, while
        // disk-backed mode remains capped at `MAX_AUTHORIZED_CACHE_ENTRIES`.
        let mut authorized = LruCache::unbounded();
        authorized.resize(NonZeroUsize::new(MAX_AUTHORIZED_CACHE_ENTRIES).unwrap());
        Self {
            l2_dir,
            max_l2_object_bytes: effective_cap,
            scope_io_lock: std::sync::RwLock::new(()),
            purge_epoch: AtomicU64::new(0),
            pending_purges: Mutex::new(HashMap::new()),
            active_trash_dirs: Mutex::new(HashSet::new()),
            l1: Mutex::new(ByteBoundedLru::new(memory_cache_bytes)),
            authorized: Mutex::new(authorized),
            inflight: Mutex::new(HashMap::new()),
            l1_hits: AtomicU64::new(0),
            l2_hits: AtomicU64::new(0),
            misses: AtomicU64::new(0),
            singleflight_coalesced: AtomicU64::new(0),
            write_through_objects: AtomicU64::new(0),
            upstream_rpcs: AtomicU64::new(0),
            l2_write_errors: AtomicU64::new(0),
            l2_evicted_objects: AtomicU64::new(0),
            l2_evicted_bytes: AtomicU64::new(0),
            l2_bytes_written_since_sweep: AtomicU64::new(0),
            l2_sweep_trigger_bytes: AtomicU64::new(0),
            l2_eviction_notify: Notify::new(),
            started_at: Instant::now(),
            last_activity_elapsed_ms: AtomicU64::new(0),
        }
    }

    pub(super) fn effective_l1_object_cap(&self) -> usize {
        self.l1
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .max_bytes
            .min(MAX_L1_OBJECT_BYTES)
    }

    pub(super) fn effective_l2_object_cap(&self) -> u64 {
        if self.l2_dir.is_some() {
            self.max_l2_object_bytes
        } else {
            0
        }
    }

    /// Returns `true` when L2 persistence is disabled (`l2_dir.is_none()` or
    /// `max_l2_object_bytes == 0`), so shared CAS scope authorizations live on L1 entries and
    /// share the `memory_cache_bytes` budget.
    pub(super) fn uses_l1_coupled_auth(&self) -> bool {
        self.effective_l2_object_cap() == 0
    }

    pub(super) fn is_pending_purge(&self, namespace_hex: &str) -> bool {
        self.pending_purges
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .contains_key(namespace_hex)
    }
    fn elapsed_ms(&self) -> u64 {
        u64::try_from(self.started_at.elapsed().as_millis()).unwrap_or(u64::MAX)
    }

    fn touch_activity(&self) {
        self.last_activity_elapsed_ms
            .store(self.elapsed_ms(), Ordering::Relaxed);
    }

    fn idle_millis(&self) -> u64 {
        self.elapsed_ms()
            .saturating_sub(self.last_activity_elapsed_ms.load(Ordering::Relaxed))
    }
}
