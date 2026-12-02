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

//! Protocol-transparent gRPC handlers for `BackendService`, `OpStoreService`, and
//! `WorkspaceService` backed by [`TwoTierCache`] and [`UpstreamPool`].
//!
//! # Authority and Crash-Safety Ordering
//! Write RPCs for strictly content-addressed payloads (`WriteFile`, `WriteFileStream`,
//! `WriteSymlink`, `WriteTree`, `WriteView`, `WriteOperation`, and `PublishOperation`) succeed
//! on jj-server before populating local L1/L2 cache; `WriteCommit` forwards without
//! write-through so `ReadCommit` always caches the server's authoritative first-writer commit.
//!
//! # Concurrency and Merge Invariants
//! Shared CAS objects (`Tree`, `File`, `Symlink`) authorize a [`CacheScope`] only on direct
//! upstream reads or direct uploads (never transitively from parent commits or trees). Cached
//! `TreeEntry` lists persist in UTF-8 byte order (`"foo" < "foo.rs"`); mutable head and
//! workspace RPCs forward straight through to jj-server.
//!
//! # Cross-Process and RPC Boundaries
//! Outbound clients match `jj_server_common::MAX_GRPC_MESSAGE_BYTES` (`64 MiB`). Every RPC enforces
//! `x-jj-server-daemon-wire-version`. Authenticated callers resolve through a RAM-only `<= 30s`
//! positive map (`SHA256(auth) -> x-jj-server-caller-key` from upstream response metadata only,
//! falling back to auth fingerprints and evicting on `UNAUTHENTICATED`). `ReadFile` and
//! `WriteFileStream` stream with `<= 4 MiB` RAM, spilling to staging up to `max_l2_object_bytes`.

use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use jj_server_common::MAX_GRPC_MESSAGE_BYTES;
use jj_server_common::backend::backend_service_client::BackendServiceClient;
use lru::LruCache;
use tonic::Status;
use tonic::metadata::MetadataMap;
use tonic::transport::Channel;

use crate::cache::{
    CacheScope, CacheStatsSnapshot, PendingPurgeGuard, TwoTierCache, fingerprint_auth_header,
    normalize_cache_upstream_url,
};
use crate::upstream::{UpstreamPool, extract_auth_header};

mod backend;
mod backend_batch;
mod backend_file;
mod backend_tree;
mod op_store;
#[cfg(test)]
mod tests;
mod workspace;

/// Maximum entries returned in a single paginated `ReadTree` slice, matching `jj-server`.
const MAX_TREE_PAGE_SIZE: usize = 20_000;

/// Maximum total entries buffered when assembling a paginated cold `ReadTree` response.
const MAX_CACHED_TREE_ENTRIES: usize = 500_000;

/// Bounded per-stream channel depth for streaming `ReadFile` and `WriteFileStream` forwarding.
const STREAM_CHANNEL_CAPACITY: usize = 8;

/// Maximum scope-isolated giant tree entries remembered for paginated pass-through.
const MAX_GIANT_TREES: usize = 1024;

/// Maximum normalized upstream origins remembered as rejecting paginated `ReadTree`.
const MAX_UNPAGINATED_TREE_ORIGINS: usize = 64;

/// Maximum `(upstream_url, repo_id) -> project_id` bindings tracked in memory so idempotent
/// `RegisterRepository` checks keep warm caches intact while binding changes trigger a purge.
const MAX_TRACKED_REPO_PROJECTS: usize = 4096;

/// Maximum in-memory verified `(upstream_url, auth_header_fingerprint) -> caller_key` entries.
const MAX_VERIFIED_CALLERS: usize = 1024;

/// Negative capability TTL for origins that rejected paginated `ReadTree` with `UNIMPLEMENTED`,
/// so upgraded servers automatically resume paginated fetching.
const UNPAGINATED_TREE_ORIGIN_TTL: Duration = Duration::from_secs(300);

/// Process-wide sequence counter for stats temp filenames so multiple `DaemonProxy` instances
/// in the same process never collide on sibling temp paths.
static STATS_TMP_SEQ: AtomicU64 = AtomicU64::new(1);

/// Key for [`DaemonProxyInner::giant_trees`]: `(namespace_hex, scope_hex, tree_id)`.
type GiantTreeKey = (String, String, Vec<u8>);

/// Key for [`DaemonProxyInner::verified_callers`]: `(normalized_upstream_url, auth_fingerprint)`.
type VerifiedCallerKey = (String, [u8; 32]);

#[derive(Clone, Debug, PartialEq, Eq)]
enum CallerIsolation {
    /// Server-verified 64-char lowercase hex SHA-256 caller key from `x-jj-server-caller-key`.
    Verified(String),
    /// Upstream server did not emit `x-jj-server-caller-key` (static Bearer auth or older server);
    /// fall back to keying the scope by the normalized `Authorization`-header fingerprint.
    RawAuthFallback,
}

#[derive(Clone, Debug)]
struct VerifiedCallerEntry {
    isolation: CallerIsolation,
    expires_at: Instant,
}

/// Bounded RAM-only state for verified caller-identity scoping and revocation tracking.
struct VerifiedCallersState {
    entries: LruCache<VerifiedCallerKey, VerifiedCallerEntry>,
    /// Per-key monotonic revocation generation recorded whenever upstream returns
    /// `UNAUTHENTICATED`. Bounded to `MAX_VERIFIED_CALLERS`; if an entry is evicted from
    /// `revoked_epochs`, `evicted_revocation_floor` advances so late-arriving responses can
    /// never resurrect a revoked credential.
    revoked_epochs: LruCache<VerifiedCallerKey, u64>,
    revocation_epoch: u64,
    evicted_revocation_floor: u64,
}

impl VerifiedCallersState {
    fn new(cap: NonZeroUsize) -> Self {
        Self {
            entries: LruCache::new(cap),
            revoked_epochs: LruCache::new(cap),
            revocation_epoch: 0,
            evicted_revocation_floor: 0,
        }
    }

    fn key_revoked_since(&self, key: &VerifiedCallerKey, epoch: u64) -> bool {
        let latest = self
            .revoked_epochs
            .peek(key)
            .copied()
            .unwrap_or(self.evicted_revocation_floor);
        latest > epoch
    }

    fn record_revocation(&mut self, key: VerifiedCallerKey) {
        self.entries.pop(&key);
        self.revocation_epoch = self.revocation_epoch.saturating_add(1);
        let epoch = self.revocation_epoch;
        if self.revoked_epochs.len() >= self.revoked_epochs.cap().get()
            && !self.revoked_epochs.contains(&key)
            && let Some((_, evicted_epoch)) = self.revoked_epochs.pop_lru()
        {
            self.evicted_revocation_floor = self.evicted_revocation_floor.max(evicted_epoch);
        }
        self.revoked_epochs.put(key, epoch);
    }
}

/// Monotonic start time and revocation generation captured immediately before dialing upstream,
/// preventing RPC latency from inflating verified caller TTLs and preventing slow in-flight
/// responses from resurrecting tokens evicted by a concurrent `UNAUTHENTICATED` rejection.
#[derive(Clone, Copy, Debug)]
pub(super) struct UpstreamAuthSnapshot {
    started_at: Instant,
    revocation_epoch: u64,
}

enum ParsedCallerHeaders<'a> {
    Absent,
    Verified { key_hex: &'a str, ttl_secs: u64 },
    Invalid,
}

pub(super) enum ResolvedScope {
    /// Unauthenticated caller or token verified in RAM within its bounded TTL window.
    Verified {
        scope: CacheScope,
        target_url: String,
        auth_header: Option<String>,
        auth_fingerprint: [u8; 32],
    },
    /// Authenticated caller whose token has not yet been verified against `target_url` within
    /// the current TTL window. Must bypass local cache reads and verify once against upstream.
    NeedsVerification {
        target_url: String,
        auth_header: String,
        namespace_id: String,
    },
}

fn parse_upstream_caller_headers(meta: &MetadataMap) -> ParsedCallerHeaders<'_> {
    let mut keys = meta.get_all(jj_server_common::CALLER_KEY_HEADER).iter();
    let mut ttls = meta
        .get_all(jj_server_common::CALLER_TTL_SECS_HEADER)
        .iter();
    match (keys.next(), keys.next(), ttls.next(), ttls.next()) {
        (None, _, None, _) => ParsedCallerHeaders::Absent,
        (Some(key_val), None, Some(ttl_val), None) => {
            let (Ok(key_str), Ok(ttl_str)) = (key_val.to_str(), ttl_val.to_str()) else {
                return ParsedCallerHeaders::Invalid;
            };
            if !jj_server_common::is_valid_caller_key_hex(key_str)
                || ttl_str.is_empty()
                || !ttl_str.bytes().all(|b| b.is_ascii_digit())
            {
                return ParsedCallerHeaders::Invalid;
            }
            let Ok(ttl_secs) = ttl_str.parse::<u64>() else {
                return ParsedCallerHeaders::Invalid;
            };
            ParsedCallerHeaders::Verified {
                key_hex: key_str,
                ttl_secs: ttl_secs.min(jj_server_common::MAX_CALLER_IDENTITY_TTL_SECS),
            }
        }
        _ => ParsedCallerHeaders::Invalid,
    }
}

#[derive(Clone)]
pub struct DaemonProxy {
    inner: Arc<DaemonProxyInner>,
}

struct DaemonProxyInner {
    cache: Arc<TwoTierCache>,
    upstream: Arc<UpstreamPool>,
    stats_path: Option<PathBuf>,
    started_at: Instant,
    /// Monotonic elapsed milliseconds since `started_at` of the last background stats flush
    /// (`u64::MAX` sentinel until the first flush).
    last_stats_flush_elapsed_ms: AtomicU64,
    stats_flush_in_flight: AtomicBool,
    /// Serializes `daemon.stats.json` writes and stores `closed` so late background flushes
    /// cannot race after shutdown.
    stats_io_lock: Mutex<bool>,
    active_rpcs: Arc<AtomicUsize>,
    max_cached_tree_entries: usize,
    max_cached_tree_bytes: usize,
    /// Scope-isolated cache of trees observed to exceed full-tree cache limits so follow-up
    /// paginated `ReadTree` calls forward straight to upstream. Keyed by
    /// `(namespace_hex, scope_hex, tree_id)` so namespace purges evict every caller variant.
    giant_trees: Mutex<LruCache<GiantTreeKey, ()>>,
    /// Per-normalized-origin negative capability cache of servers that rejected `page_size > 0`
    /// `ReadTree` with `UNIMPLEMENTED`, avoiding two sequential RPCs per cold unpaginated tree.
    unpaginated_tree_origins: Mutex<LruCache<String, Instant>>,
    /// Bounded LRU map of `namespace_hex` (`(normalized_upstream_url, repo_id)`) to the last
    /// authoritative `project_id` returned by `RegisterRepository`, cleared on namespace purge.
    repo_projects: Mutex<LruCache<String, String>>,
    /// RAM-only positive cache mapping `(normalized_upstream_url, SHA256(auth_header))` to a
    /// server-verified stable caller key (or raw-auth fallback) with a bounded `<= 30s` TTL,
    /// plus monotonic revocation epochs. Never persisted to disk and never caches negative
    /// authentication denials.
    verified_callers: Mutex<VerifiedCallersState>,
}

struct ActiveRpcGuard {
    active_rpcs: Arc<AtomicUsize>,
    cache: Arc<TwoTierCache>,
}

impl Drop for ActiveRpcGuard {
    fn drop(&mut self) {
        // Refresh idle timestamp before decrementing so the idle watchdog never fires
        // immediately when a long-running RPC finishes.
        self.cache.touch_activity();
        self.active_rpcs.fetch_sub(1, Ordering::AcqRel);
    }
}

fn write_stats_file(path: &Path, stats: &CacheStatsSnapshot) {
    let Ok(json) = serde_json::to_vec_pretty(stats) else {
        return;
    };
    let seq = STATS_TMP_SEQ.fetch_add(1, Ordering::Relaxed);
    let tmp = path.with_extension(format!("json.tmp.{}.{seq}", std::process::id()));
    let _ = std::fs::remove_file(&tmp);
    let res = (|| -> std::io::Result<()> {
        use std::io::Write as _;
        let mut opts = std::fs::OpenOptions::new();
        opts.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            opts.mode(0o600);
        }
        {
            let mut file = opts.open(&tmp)?;
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                file.set_permissions(std::fs::Permissions::from_mode(0o600))?;
            }
            file.write_all(&json)?;
        }
        std::fs::rename(&tmp, path)?;
        Ok(())
    })();
    if res.is_err() {
        let _ = std::fs::remove_file(&tmp);
    }
}

fn validate_optional_path(path: &str) -> Result<(), Status> {
    jj_server_common::validate_optional_repo_path(path).map_err(Status::invalid_argument)
}

fn backend_client(channel: Channel) -> BackendServiceClient<Channel> {
    BackendServiceClient::new(channel)
        .max_decoding_message_size(MAX_GRPC_MESSAGE_BYTES)
        .max_encoding_message_size(MAX_GRPC_MESSAGE_BYTES)
}

impl DaemonProxy {
    pub fn new(
        cache: Arc<TwoTierCache>,
        upstream: Arc<UpstreamPool>,
        stats_path: Option<PathBuf>,
    ) -> Self {
        Self::new_with_tree_limits(
            cache,
            upstream,
            stats_path,
            MAX_CACHED_TREE_ENTRIES,
            MAX_GRPC_MESSAGE_BYTES,
        )
    }

    fn new_with_tree_limits(
        cache: Arc<TwoTierCache>,
        upstream: Arc<UpstreamPool>,
        stats_path: Option<PathBuf>,
        max_cached_tree_entries: usize,
        max_cached_tree_bytes: usize,
    ) -> Self {
        Self {
            inner: Arc::new(DaemonProxyInner {
                cache,
                upstream,
                stats_path,
                started_at: Instant::now(),
                last_stats_flush_elapsed_ms: AtomicU64::new(u64::MAX),
                stats_flush_in_flight: AtomicBool::new(false),
                stats_io_lock: Mutex::new(false),
                active_rpcs: Arc::new(AtomicUsize::new(0)),
                max_cached_tree_entries,
                max_cached_tree_bytes,
                giant_trees: Mutex::new(LruCache::new(NonZeroUsize::new(MAX_GIANT_TREES).unwrap())),
                unpaginated_tree_origins: Mutex::new(LruCache::new(
                    NonZeroUsize::new(MAX_UNPAGINATED_TREE_ORIGINS).unwrap(),
                )),
                repo_projects: Mutex::new(LruCache::new(
                    NonZeroUsize::new(MAX_TRACKED_REPO_PROJECTS).unwrap(),
                )),
                verified_callers: Mutex::new(VerifiedCallersState::new(
                    NonZeroUsize::new(MAX_VERIFIED_CALLERS).unwrap(),
                )),
            }),
        }
    }

    fn track_active_rpc(&self) -> ActiveRpcGuard {
        self.inner.active_rpcs.fetch_add(1, Ordering::AcqRel);
        self.inner.cache.touch_activity();
        ActiveRpcGuard {
            active_rpcs: Arc::clone(&self.inner.active_rpcs),
            cache: Arc::clone(&self.inner.cache),
        }
    }

    fn begin_rpc(&self, meta: &MetadataMap) -> Result<ActiveRpcGuard, Status> {
        crate::validate_daemon_wire_version(meta)?;
        Ok(self.track_active_rpc())
    }

    pub fn active_rpcs(&self) -> usize {
        self.inner.active_rpcs.load(Ordering::Acquire)
    }

    pub fn flush_stats_now(&self) {
        let Some(path) = &self.inner.stats_path else {
            return;
        };
        let closed = self
            .inner
            .stats_io_lock
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if *closed {
            return;
        }
        let stats = self.inner.cache.stats();
        write_stats_file(path, &stats);
    }

    /// Stops further background stats flushes, waits for any in-flight flush to finish,
    /// and optionally writes one final snapshot before daemon exit.
    pub(crate) async fn shutdown_stats(&self, write_final: bool) {
        let proxy = self.clone();
        let _ = tokio::task::spawn_blocking(move || {
            let mut closed = proxy
                .inner
                .stats_io_lock
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            *closed = true;
            if write_final && let Some(path) = &proxy.inner.stats_path {
                let stats = proxy.inner.cache.stats();
                write_stats_file(path, &stats);
            }
        })
        .await;
    }

    fn elapsed_ms(&self) -> u64 {
        // Reserve `u64::MAX` as the "never flushed" sentinel.
        u64::try_from(self.inner.started_at.elapsed().as_millis())
            .unwrap_or(u64::MAX - 1)
            .min(u64::MAX - 1)
    }

    pub(crate) fn maybe_flush_stats(&self) {
        let Some(path) = self.inner.stats_path.clone() else {
            return;
        };
        let now = self.elapsed_ms();
        let prev = self
            .inner
            .last_stats_flush_elapsed_ms
            .load(Ordering::Relaxed);
        if prev != u64::MAX && now.saturating_sub(prev) < 25 {
            return;
        }
        if self
            .inner
            .stats_flush_in_flight
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Relaxed)
            .is_err()
        {
            return;
        }
        if self
            .inner
            .last_stats_flush_elapsed_ms
            .compare_exchange(prev, now, Ordering::Relaxed, Ordering::Relaxed)
            .is_err()
        {
            self.inner
                .stats_flush_in_flight
                .store(false, Ordering::Release);
            return;
        }
        let proxy = self.clone();
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn_blocking(move || {
                struct ResetInFlight(Arc<DaemonProxyInner>);
                impl Drop for ResetInFlight {
                    fn drop(&mut self) {
                        self.0.stats_flush_in_flight.store(false, Ordering::Release);
                    }
                }
                let _reset = ResetInFlight(Arc::clone(&proxy.inner));
                let closed = proxy
                    .inner
                    .stats_io_lock
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                if *closed {
                    return;
                }
                let stats = proxy.inner.cache.stats();
                write_stats_file(&path, &stats);
            });
        } else {
            let closed = self
                .inner
                .stats_io_lock
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            if !*closed {
                let stats = self.inner.cache.stats();
                write_stats_file(&path, &stats);
            }
            self.inner
                .stats_flush_in_flight
                .store(false, Ordering::Release);
        }
    }

    fn scope_for_isolation(
        target_url: &str,
        namespace_id: &str,
        auth_header: Option<&str>,
        isolation: &CallerIsolation,
    ) -> CacheScope {
        match isolation {
            CallerIsolation::Verified(key_hex) => {
                CacheScope::new_with_verified_caller(target_url, namespace_id, key_hex)
            }
            CallerIsolation::RawAuthFallback => {
                CacheScope::new_with_auth(target_url, namespace_id, auth_header)
            }
        }
    }

    /// Resolves the cache scope for an inbound read RPC. Unauthenticated requests resolve
    /// immediately; authenticated requests resolve from the RAM-only `verified_callers` cache
    /// when a fresh (`<= 30s`) server-verified entry exists, and otherwise return
    /// [`ResolvedScope::NeedsVerification`] so the handler verifies once against upstream before
    /// reading from L1/L2 cache.
    pub(super) fn resolve_scope_for(
        &self,
        meta: &MetadataMap,
        namespace_id: &str,
    ) -> Result<ResolvedScope, Status> {
        let target_url = self.inner.upstream.resolve_target_url(meta)?.to_string();
        let auth_header = extract_auth_header(meta)?;
        let Some(auth) = auth_header else {
            return Ok(ResolvedScope::Verified {
                scope: CacheScope::new_with_auth(&target_url, namespace_id, None),
                target_url,
                auth_header: None,
                auth_fingerprint: fingerprint_auth_header(None),
            });
        };
        let auth_fingerprint = fingerprint_auth_header(Some(&auth));
        let key = (normalize_cache_upstream_url(&target_url), auth_fingerprint);
        let now = Instant::now();
        let cached = {
            let mut state = self
                .inner
                .verified_callers
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            if let Some(entry) = state.entries.get(&key) {
                if entry.expires_at > now {
                    Some(entry.isolation.clone())
                } else {
                    state.entries.pop(&key);
                    None
                }
            } else {
                None
            }
        };
        match cached {
            Some(isolation) => Ok(ResolvedScope::Verified {
                scope: Self::scope_for_isolation(
                    &target_url,
                    namespace_id,
                    Some(&auth),
                    &isolation,
                ),
                target_url,
                auth_header: Some(auth),
                auth_fingerprint,
            }),
            None => Ok(ResolvedScope::NeedsVerification {
                target_url,
                auth_header: auth,
                namespace_id: namespace_id.to_string(),
            }),
        }
    }

    /// Captures the monotonic RPC start time and revocation generation immediately before dialing
    /// upstream so responses cannot inflate TTLs by RPC latency or resurrect credentials evicted
    /// while the request was in flight.
    pub(super) fn capture_auth_snapshot(&self) -> UpstreamAuthSnapshot {
        let state = self
            .inner
            .verified_callers
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        UpstreamAuthSnapshot {
            started_at: Instant::now(),
            revocation_epoch: state.revocation_epoch,
        }
    }

    /// Records the server's verified caller identity (from upstream response metadata only, never
    /// from inbound client headers) into the RAM-only `verified_callers` map and returns the
    /// resulting [`CacheScope`] for `namespace_id`.
    pub(super) fn record_upstream_caller_scope(
        &self,
        target_url: &str,
        namespace_id: &str,
        auth_header: Option<&str>,
        resp_meta: &MetadataMap,
        auth_snap: UpstreamAuthSnapshot,
    ) -> CacheScope {
        let Some(auth) = auth_header else {
            return CacheScope::new_with_auth(target_url, namespace_id, None);
        };
        let key = (
            normalize_cache_upstream_url(target_url),
            fingerprint_auth_header(Some(auth)),
        );
        let now = Instant::now();
        let insert_if_fresh =
            |state: &mut VerifiedCallersState, isolation: CallerIsolation, ttl_secs: u64| {
                if state.key_revoked_since(&key, auth_snap.revocation_epoch) {
                    return;
                }
                if ttl_secs == 0 {
                    // `ttl_secs == 0`: valid for this response only (expiring leeway token or
                    // server-side caching disabled); do not retain in RAM.
                    state.entries.pop(&key);
                    return;
                }
                let Some(expires_at) = auth_snap
                    .started_at
                    .checked_add(Duration::from_secs(ttl_secs))
                    .filter(|&exp| exp > now)
                else {
                    return;
                };
                let effective_expires_at = match state.entries.peek(&key) {
                    Some(existing)
                        if existing.isolation == isolation && existing.expires_at > expires_at =>
                    {
                        existing.expires_at
                    }
                    _ => expires_at,
                };
                state.entries.put(
                    key.clone(),
                    VerifiedCallerEntry {
                        isolation,
                        expires_at: effective_expires_at,
                    },
                );
            };

        match parse_upstream_caller_headers(resp_meta) {
            ParsedCallerHeaders::Verified { key_hex, ttl_secs } => {
                let mut state = self
                    .inner
                    .verified_callers
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                insert_if_fresh(
                    &mut state,
                    CallerIsolation::Verified(key_hex.to_string()),
                    ttl_secs,
                );
                CacheScope::new_with_verified_caller(target_url, namespace_id, key_hex)
            }
            ParsedCallerHeaders::Absent => {
                let mut state = self
                    .inner
                    .verified_callers
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                insert_if_fresh(
                    &mut state,
                    CallerIsolation::RawAuthFallback,
                    jj_server_common::MAX_CALLER_IDENTITY_TTL_SECS,
                );
                CacheScope::new_with_auth(target_url, namespace_id, Some(auth))
            }
            ParsedCallerHeaders::Invalid => {
                // Fail closed on malformed/duplicate caller headers: evict any prior RAM entry
                // (unless already superseded by a revocation) and fall back to raw auth-header
                // isolation without caching the mapping.
                let mut state = self
                    .inner
                    .verified_callers
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                if !state.key_revoked_since(&key, auth_snap.revocation_epoch) {
                    state.entries.pop(&key);
                }
                CacheScope::new_with_auth(target_url, namespace_id, Some(auth))
            }
        }
    }

    pub(super) fn record_upstream_caller(
        &self,
        target_url: &str,
        auth_header: Option<&str>,
        resp_meta: &MetadataMap,
        auth_snap: UpstreamAuthSnapshot,
    ) {
        if auth_header.is_some() {
            let _ = self.record_upstream_caller_scope(
                target_url,
                "",
                auth_header,
                resp_meta,
                auth_snap,
            );
        }
    }

    pub(super) fn record_upstream_caller_from_meta(
        &self,
        req_meta: &MetadataMap,
        resp_meta: &MetadataMap,
        auth_snap: UpstreamAuthSnapshot,
    ) {
        if let Ok(target_url) = self.inner.upstream.resolve_target_url(req_meta)
            && let Ok(Some(auth)) = extract_auth_header(req_meta)
        {
            self.record_upstream_caller(&target_url, Some(&auth), resp_meta, auth_snap);
        }
    }

    /// Immediately evicts any cached RAM `token -> caller_key` mapping when upstream rejects
    /// the credential with `UNAUTHENTICATED` and advances the key's revocation epoch so slower
    /// in-flight RPCs cannot resurrect it.
    pub(super) fn evict_caller_on_unauthenticated(
        &self,
        target_url: &str,
        auth_header: Option<&str>,
        status: &Status,
    ) {
        if status.code() != tonic::Code::Unauthenticated {
            return;
        }
        let Some(auth) = auth_header else {
            return;
        };
        let key = (
            normalize_cache_upstream_url(target_url),
            fingerprint_auth_header(Some(auth)),
        );
        let mut state = self
            .inner
            .verified_callers
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        state.record_revocation(key);
    }

    pub(super) fn evict_caller_on_unauthenticated_from_meta(
        &self,
        req_meta: &MetadataMap,
        status: &Status,
    ) {
        if status.code() != tonic::Code::Unauthenticated {
            return;
        }
        if let Ok(target_url) = self.inner.upstream.resolve_target_url(req_meta)
            && let Ok(Some(auth)) = extract_auth_header(req_meta)
        {
            self.evict_caller_on_unauthenticated(&target_url, Some(&auth), status);
        }
    }

    /// Captures an [`UpstreamAuthSnapshot`] immediately before polling `rpc`, then updates or
    /// evicts `verified_callers` based on the upstream result.
    pub(super) async fn call_upstream<T, F>(
        &self,
        req_meta: &MetadataMap,
        rpc: F,
    ) -> Result<T, Status>
    where
        F: std::future::Future<Output = Result<tonic::Response<T>, Status>>,
    {
        let auth_snap = self.capture_auth_snapshot();
        self.finish_upstream_response(req_meta, auth_snap, rpc.await)
    }

    /// Helper for uncached pass-through upstream calls whose future was started earlier: updates
    /// `verified_callers` on `Ok` (anchored to `auth_snap`) and evicts on `UNAUTHENTICATED`.
    pub(super) fn finish_upstream_response<T>(
        &self,
        req_meta: &MetadataMap,
        auth_snap: UpstreamAuthSnapshot,
        res: Result<tonic::Response<T>, Status>,
    ) -> Result<T, Status> {
        match res {
            Ok(resp) => {
                self.record_upstream_caller_from_meta(req_meta, resp.metadata(), auth_snap);
                Ok(resp.into_inner())
            }
            Err(status) => {
                self.evict_caller_on_unauthenticated_from_meta(req_meta, &status);
                Err(status)
            }
        }
    }

    fn is_giant_tree(&self, key: &GiantTreeKey) -> bool {
        self.inner
            .giant_trees
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(key)
            .is_some()
    }

    fn record_giant_tree(&self, key: GiantTreeKey, expected_epoch: u64) {
        let mut cache = self
            .inner
            .giant_trees
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if !self.inner.cache.is_pending_purge_hex(&key.0)
            && self.inner.cache.purge_epoch() == expected_epoch
        {
            cache.put(key, ());
        }
    }

    pub(super) fn purge_giant_trees_for_namespace(&self, upstream_url: &str, namespace_id: &str) {
        let namespace_hex = CacheScope::namespace_hex_for(upstream_url, namespace_id);
        let mut cache = self
            .inner
            .giant_trees
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let doomed: Vec<GiantTreeKey> = cache
            .iter()
            .filter(|(k, _)| k.0 == namespace_hex)
            .map(|(k, _)| k.clone())
            .collect();
        for key in doomed {
            cache.pop(&key);
        }
    }

    pub(super) fn last_seen_repo_project(&self, namespace_hex: &str) -> Option<String> {
        self.inner
            .repo_projects
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(namespace_hex)
            .cloned()
    }

    pub(super) fn record_repo_project(
        &self,
        namespace_hex: String,
        project_id: String,
        expected_epoch: u64,
    ) {
        let mut map = self
            .inner
            .repo_projects
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if !self.inner.cache.is_pending_purge_hex(&namespace_hex)
            && self.inner.cache.purge_epoch() == expected_epoch
        {
            map.put(namespace_hex, project_id);
        }
    }

    pub(super) fn clear_repo_project_for_namespace(&self, upstream_url: &str, namespace_id: &str) {
        let namespace_hex = CacheScope::namespace_hex_for(upstream_url, namespace_id);
        self.inner
            .repo_projects
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .pop(&namespace_hex);
    }

    /// Purges L1/L2 namespace entries and authorization markers in `TwoTierCache` (advancing
    /// `purge_epoch`), then removes all matching `giant_trees` and `repo_projects` entries so an
    /// in-flight `ReadTree` or `RegisterRepository` racing a delete or re-register cannot
    /// repopulate stale state.
    pub(super) async fn purge_namespace_state(&self, upstream_url: &str, namespace_id: &str) {
        self.inner
            .cache
            .purge_namespace(upstream_url, namespace_id)
            .await;
        self.purge_giant_trees_for_namespace(upstream_url, namespace_id);
        self.clear_repo_project_for_namespace(upstream_url, namespace_id);
    }

    pub(super) async fn purge_namespace_state_with_guard(
        &self,
        upstream_url: &str,
        namespace_id: &str,
        pending_guard: PendingPurgeGuard,
    ) {
        self.inner
            .cache
            .purge_namespace_with_guard(upstream_url, namespace_id, pending_guard)
            .await;
        self.purge_giant_trees_for_namespace(upstream_url, namespace_id);
        self.clear_repo_project_for_namespace(upstream_url, namespace_id);
    }

    fn is_unpaginated_tree_origin(&self, origin: &str) -> bool {
        let mut cache = self
            .inner
            .unpaginated_tree_origins
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let Some(&recorded_at) = cache.get(origin) else {
            return false;
        };
        if recorded_at.elapsed() < UNPAGINATED_TREE_ORIGIN_TTL {
            true
        } else {
            cache.pop(origin);
            false
        }
    }

    fn record_unpaginated_tree_origin(&self, origin: String) {
        self.inner
            .unpaginated_tree_origins
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .put(origin, Instant::now());
    }

    fn clear_unpaginated_tree_origin(&self, origin: &str) {
        self.inner
            .unpaginated_tree_origins
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .pop(origin);
    }
}
