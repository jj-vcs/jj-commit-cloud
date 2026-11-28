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

//! Replication-aware `BlobStore` coordinator resolving Cloud Storage replication skew.
//!
//! # Authority and Crash-Safety Ordering
//! Writes complete once persisted to the local `BlobStore` before `CompositeStore` publishes
//! `BlobRecord` in `MetadataStore`; optional `async_write_fanout` is a best-effort background
//! copy (bounded pool, dropped on saturation, not retried, not persisted across restarts).
//! Cross-region read skew is bridged via: (1) an opt-in byte-bounded LRU cache (`0` bytes by
//! default) for blobs up to [`SMALL_BLOB_MAX_BYTES`]; (2) peer fallback on local misses,
//! `Unavailable`, or corruption, with background read-repair on buffered full reads after clean
//! local `404` misses (large streamed/ranged reads do not backfill locally); and (3) optional
//! visibility retry. `integrity_verifier` validates buffered full reads (`get_blob`, inline
//! payloads, and `<= SMALL_BLOB_MAX_BYTES` full reads/fan-out) and enables streaming Git SHA-1
//! checks on large-file fan-out; streaming/ranged reads rely on transport/object-store checksums.
//!
//! # Concurrency and Merge Invariants
//! Concurrent misses coalesce via a detached per-digest singleflight `watch` channel.
//! Background read-repair and write fan-out share `DEFAULT_MAX_BACKGROUND_TASKS`.
//!
//! # Cross-Process and RPC Boundaries
//! With peers or a retry budget, `ReplicatedBlobStore` owns initial read failover while wrapped
//! Cloud Storage backends disable initial read retries (`disable_read_retries`) and keep upload
//! retries and mid-stream resume active; single-replica blobs (local-only, or sole-peer after a
//! clean local miss) retry `Unavailable` once when `replication_retry_budget` is zero.
//! `ResourceExhausted` fails immediately without retrying or failing over to subsequent peers.

use std::collections::{HashMap, HashSet, VecDeque};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use tokio::sync::{Semaphore, watch};
use tokio::time::Instant;
use tracing::warn;

use super::{
    BlobRecord, BlobStore, MetadataStore, StoreError, StoreResult, expected_range_len,
    slice_blob_range,
};

mod repair;
mod streaming;
#[cfg(test)]
mod tests;

/// Ranged reads of blobs up to this size fetch and cache the whole object. Ranged reads of
/// larger blobs are forwarded by range and bypass the cache.
pub const SMALL_BLOB_MAX_BYTES: u64 = 1024 * 1024;
/// Maximum concurrent background read-repair and peer write fan-out tasks.
pub const DEFAULT_MAX_BACKGROUND_TASKS: usize = 64;
/// Base timeout for a detached singleflight full-blob fetch before the leader gives up and clears
/// its in-flight entry so subsequent reads are not wedged by a stalled backend. Sits above the
/// 30s RPC/transaction timeouts (`RW_TRANSACTION_TIMEOUT`, `WORKSPACE_SYNC_TIMEOUT`) for
/// cross-region reads while staying well below `STANDALONE_SDK_RETRY_TIME_LIMIT` (300s).
pub const SINGLEFLIGHT_FETCH_TIMEOUT: Duration = Duration::from_secs(60);
/// Granularity for background fan-out spill disk permits (1 KiB), matching `CommitCloudBackendService`.
pub(super) const SPILL_PERMIT_QUANTUM_BYTES: u64 = 1024;
/// Upper bound on per-read visibility-lag retry windows so extreme configs cannot overflow `Instant`.
const MAX_REPLICATION_RETRY_BUDGET: Duration = Duration::from_secs(3600);
/// Maximum exponential backoff step between visibility-lag retries.
const MAX_RETRY_BACKOFF: Duration = Duration::from_millis(250);
/// Bounded backoff before retrying a single-replica local or sole-peer read once after a transient
/// `Unavailable` error when peers are configured (suppressing SDK initial read retries via
/// `disable_read_retries`) and `replication_retry_budget` is zero.
pub(super) const SINGLE_REPLICA_TRANSIENT_RETRY_BACKOFF: Duration = Duration::from_millis(50);

/// Optional content integrity verifier invoked on buffered full-blob reads (`ReadSpan::Full`),
/// inline payloads, and small-file (`<= SMALL_BLOB_MAX_BYTES`) write fan-out before returning
/// bytes, populating the LRU cache, or spawning local read-repair. When configured, large-file
/// (`> SMALL_BLOB_MAX_BYTES`) background write fan-out also verifies the streaming Git blob SHA-1
/// while staging; streaming full reads and ranged reads rely on transport/object-store checksums
/// (streaming read SHA-1 verification is deferred to a follow-up). Returns `true` when `content`
/// matches `blob_id`.
pub type BlobIntegrityVerifier = Arc<dyn Fn(&[u8], &[u8]) -> bool + Send + Sync>;

/// Standard integrity verifier checking that `content` matches the 20-byte Git blob SHA-1
/// digest `blob_id`.
pub fn verify_git_blob_sha1(blob_id: &[u8], content: &[u8]) -> bool {
    crate::hash_utils::verify_git_blob_hash(blob_id, content)
}

#[derive(Clone)]
pub struct ReplicatedBlobStoreConfig {
    /// Opt-in maximum total bytes retained in the in-memory read-through LRU cache (`0` disables
    /// cross-request blob caching by default; set a non-zero capacity for single-tenant runs).
    pub cache_capacity_bytes: usize,
    /// Total retry window for a metadata-confirmed blob that no store returns. Zero disables
    /// the retry: Cloud Storage buckets have read-after-write consistency and lag between
    /// buckets is handled by peer fallback.
    pub replication_retry_budget: Duration,
    /// Initial retry delay before exponential backoff.
    pub initial_retry_backoff: Duration,
    /// Best-effort asynchronous copy of uploaded blobs to configured peer stores after the
    /// primary write and metadata publication succeed. Writes are acknowledged once persisted to
    /// the local store; background fan-out shares a bounded task pool
    /// (`DEFAULT_MAX_BACKGROUND_TASKS`), drops work with a warning when saturated, does not retry
    /// on failure, and is not persisted across restarts.
    pub async_write_fanout: bool,
    /// Optional content-digest verifier invoked on buffered full-blob reads (`get_blob`, buffered
    /// full reads through `get_blob_range_with_record`, `<= SMALL_BLOB_MAX_BYTES` streams and
    /// file write fan-out, and inline payloads) from both local and peer stores before serving,
    /// caching, or spawning read-repair.
    ///
    /// Streaming full reads (`> SMALL_BLOB_MAX_BYTES`) and ranged reads do not invoke this
    /// verifier and rely on transport/object-store checksums (such as Cloud Storage CRC32C);
    /// streaming read SHA-1 verification is deferred to a follow-up.
    ///
    /// Defaults to `None` so synthetic `BlobStore` contract tests with arbitrary keys remain
    /// supported; production wiring passes [`verify_git_blob_sha1`]. When set, large-file
    /// (`> SMALL_BLOB_MAX_BYTES`) background write fan-out also verifies the streaming Git blob
    /// SHA-1 while staging.
    pub integrity_verifier: Option<BlobIntegrityVerifier>,
    /// Optional directory for temporary files staged during large-blob background write fan-out
    /// (defaults to the OS temp directory when unset).
    pub spill_dir: Option<PathBuf>,
    /// Maximum concurrent staged bytes for large-blob background write fan-out (`0` disables
    /// disk-staged fan-out). Enforced by a semaphore separate from `CommitCloudBackendService`'s
    /// upload spill budget so foreground uploads stay isolated from background fan-out; peak
    /// `--spill-dir` usage can therefore reach up to 2x the configured budget when both are
    /// active. Defaults to `DEFAULT_STREAM_SPILL_BUDGET_BYTES` (1 GiB).
    pub spill_budget_bytes: u64,
}

impl std::fmt::Debug for ReplicatedBlobStoreConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ReplicatedBlobStoreConfig")
            .field("cache_capacity_bytes", &self.cache_capacity_bytes)
            .field("replication_retry_budget", &self.replication_retry_budget)
            .field("initial_retry_backoff", &self.initial_retry_backoff)
            .field("async_write_fanout", &self.async_write_fanout)
            .field("integrity_verifier", &self.integrity_verifier.is_some())
            .field("spill_dir", &self.spill_dir)
            .field("spill_budget_bytes", &self.spill_budget_bytes)
            .finish()
    }
}

impl Default for ReplicatedBlobStoreConfig {
    fn default() -> Self {
        Self {
            cache_capacity_bytes: 0,
            replication_retry_budget: Duration::ZERO,
            initial_retry_backoff: Duration::from_millis(20),
            async_write_fanout: false,
            integrity_verifier: None,
            spill_dir: None,
            spill_budget_bytes: crate::backend::DEFAULT_STREAM_SPILL_BUDGET_BYTES,
        }
    }
}

#[derive(Debug, Default)]
pub struct ReplicationStats {
    pub cache_hits: AtomicU64,
    pub cache_misses: AtomicU64,
    pub local_hits: AtomicU64,
    pub local_corruption: AtomicU64,
    pub origin_fallbacks: AtomicU64,
    pub read_repairs_completed: AtomicU64,
    pub read_repairs_deduplicated: AtomicU64,
    pub visibility_lag_retries: AtomicU64,
    pub singleflight_coalesced: AtomicU64,
}

/// Fixed per-entry metadata overhead covering `HashMap` and `VecDeque` slots so tiny blobs
/// cannot grow the LRU tables without bound.
const LRU_ENTRY_OVERHEAD_BYTES: usize =
    std::mem::size_of::<(Vec<u8>, (Bytes, u64))>() + std::mem::size_of::<(Vec<u8>, u64)>();

fn entry_cost_bytes_for_len(blob_id_len: usize, data_len: usize) -> usize {
    data_len
        .saturating_add(blob_id_len.saturating_mul(2))
        .saturating_add(LRU_ENTRY_OVERHEAD_BYTES)
}

fn entry_cost_bytes(blob_id: &[u8], data: &Bytes) -> usize {
    entry_cost_bytes_for_len(blob_id.len(), data.len())
}

#[derive(Debug)]
struct ByteBoundedLruCache {
    capacity_bytes: usize,
    used_bytes: usize,
    entries: HashMap<Vec<u8>, (Bytes, u64)>,
    order: VecDeque<(Vec<u8>, u64)>,
    tick: u64,
}

impl ByteBoundedLruCache {
    fn new(capacity_bytes: usize) -> Self {
        Self {
            capacity_bytes,
            used_bytes: 0,
            entries: HashMap::new(),
            order: VecDeque::new(),
            tick: 0,
        }
    }

    fn contains_key(&self, blob_id: &[u8]) -> bool {
        self.capacity_bytes > 0 && self.entries.contains_key(blob_id)
    }

    fn cached_len(&self, blob_id: &[u8]) -> Option<u64> {
        if self.capacity_bytes == 0 {
            return None;
        }
        self.entries.get(blob_id).map(|(data, _)| data.len() as u64)
    }

    fn get(&mut self, blob_id: &[u8]) -> Option<Bytes> {
        if self.capacity_bytes == 0 {
            return None;
        }
        let data = self.entries.get(blob_id)?.0.clone();
        self.tick = self.tick.wrapping_add(1);
        let gen_id = self.tick;
        if let Some(entry) = self.entries.get_mut(blob_id) {
            entry.1 = gen_id;
        }
        self.order.push_back((blob_id.to_vec(), gen_id));
        self.maybe_compact_order();
        Some(data)
    }

    fn insert(&mut self, blob_id: &[u8], data: Bytes) {
        let entry_cost = entry_cost_bytes(blob_id, &data);
        if self.capacity_bytes == 0 || entry_cost > self.capacity_bytes {
            return;
        }
        if let Some((prev, _)) = self.entries.remove(blob_id) {
            self.used_bytes = self
                .used_bytes
                .saturating_sub(entry_cost_bytes(blob_id, &prev));
        }
        while self.used_bytes.saturating_add(entry_cost) > self.capacity_bytes {
            let Some((evict_key, evict_gen)) = self.order.pop_front() else {
                break;
            };
            if let Some((_, current_gen)) = self.entries.get(&evict_key)
                && *current_gen == evict_gen
                && let Some((removed, _)) = self.entries.remove(&evict_key)
            {
                self.used_bytes = self
                    .used_bytes
                    .saturating_sub(entry_cost_bytes(&evict_key, &removed));
            }
        }
        self.tick = self.tick.wrapping_add(1);
        let gen_id = self.tick;
        self.used_bytes = self.used_bytes.saturating_add(entry_cost);
        self.entries.insert(blob_id.to_vec(), (data, gen_id));
        self.order.push_back((blob_id.to_vec(), gen_id));
        self.maybe_compact_order();
    }

    fn maybe_compact_order(&mut self) {
        if self.order.len() > self.entries.len().saturating_mul(4).max(64) {
            self.compact_order();
        }
    }

    fn compact_order(&mut self) {
        self.order.retain(|(k, g)| {
            self.entries
                .get(k)
                .is_some_and(|(_, active_gen)| active_gen == g)
        });
    }
}

type InflightResult = StoreResult<Option<Bytes>>;
type InflightMap = HashMap<Vec<u8>, watch::Receiver<Option<InflightResult>>>;

struct InflightGuard {
    inner: Arc<ReplicatedInner>,
    blob_id: Vec<u8>,
    tx: Option<watch::Sender<Option<InflightResult>>>,
}

impl InflightGuard {
    fn complete(mut self, outcome: InflightResult) {
        self.inner
            .inflight
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&self.blob_id);
        if let Some(tx) = self.tx.take() {
            let _ = tx.send(Some(outcome));
        }
    }
}

impl Drop for InflightGuard {
    fn drop(&mut self) {
        if let Some(tx) = self.tx.take() {
            self.inner
                .inflight
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .remove(&self.blob_id);
            let _ = tx.send(Some(Err(StoreError::Backend(
                "singleflight blob fetch task terminated before completion".to_string(),
            ))));
        }
    }
}

fn validate_full_blob_size(blob_id: &[u8], bytes: &Bytes, expected_size: u64) -> StoreResult<()> {
    if bytes.len() as u64 != expected_size {
        return Err(StoreError::Corruption(format!(
            "blob {} has {} bytes, recorded content_size is {expected_size}",
            hex::encode(blob_id),
            bytes.len()
        )));
    }
    Ok(())
}

/// Bytes of a blob that a fetch returns.
#[derive(Clone, Copy, Debug)]
enum ReadSpan {
    /// The whole object. Small results are cached, and peer hits start a read-repair.
    Full,
    /// `length` bytes from `offset`, clamped to the object. Results are neither cached nor
    /// repaired.
    Range { offset: u64, length: u64 },
}

impl ReadSpan {
    async fn read_from(
        self,
        store: &dyn BlobStore,
        blob_id: &[u8],
        known_record: Option<&BlobRecord>,
    ) -> StoreResult<Option<Bytes>> {
        match self {
            ReadSpan::Full => match known_record {
                Some(record) => store.get_blob_range_with_record(record, 0, None).await,
                None => store.get_blob(blob_id).await,
            },
            ReadSpan::Range { offset, length } => match known_record {
                Some(record) => {
                    store
                        .get_blob_range_with_record(record, offset, Some(length))
                        .await
                }
                None => store.get_blob_range(blob_id, offset, Some(length)).await,
            },
        }
    }

    fn slice(self, full: &Bytes) -> StoreResult<Bytes> {
        match self {
            ReadSpan::Full => Ok(full.clone()),
            ReadSpan::Range { offset, length } => slice_blob_range(full, offset, Some(length)),
        }
    }

    fn validate_size(self, blob_id: &[u8], bytes: &Bytes, record: &BlobRecord) -> StoreResult<()> {
        match self {
            ReadSpan::Full => validate_full_blob_size(blob_id, bytes, record.content_size),
            ReadSpan::Range { offset, length } => {
                let expected_len = expected_range_len(record.content_size, offset, Some(length));
                if bytes.len() as u64 != expected_len {
                    return Err(StoreError::Corruption(format!(
                        "blob {} length mismatch at offset {offset}: expected {expected_len} bytes, got {} bytes",
                        hex::encode(blob_id),
                        bytes.len()
                    )));
                }
                Ok(())
            }
        }
    }
}

/// Errors after which another attempt or another store may still succeed.
///
/// `StoreError::ResourceExhausted` is intentionally excluded: quota and rate-limit rejections
/// must fail immediately without retrying, falling into a retry loop, or remapping to another
/// error code.
fn is_transient(err: &StoreError) -> bool {
    matches!(err, StoreError::Unavailable(_))
}

/// Errors observed across local and peer read attempts in one fetch round, keeping transient
/// failures distinct from permanent peer errors and `ResourceExhausted` so retries never run
/// after `ResourceExhausted` or permanent-only failures and `ResourceExhausted` is never masked.
#[derive(Default)]
struct AttemptErrors {
    resource_exhausted: Option<StoreError>,
    transient: Option<StoreError>,
    non_transient: Option<StoreError>,
}

impl AttemptErrors {
    fn record(&mut self, err: StoreError) {
        if matches!(err, StoreError::ResourceExhausted(_)) {
            self.resource_exhausted = Some(err);
        } else if is_transient(&err) {
            self.transient = Some(err);
        } else {
            self.non_transient = Some(err);
        }
    }

    fn clear(&mut self) {
        self.resource_exhausted = None;
        self.transient = None;
        self.non_transient = None;
    }

    fn should_skip_retry(&self) -> bool {
        self.resource_exhausted.is_some()
            || (self.non_transient.is_some() && self.transient.is_none())
    }

    pub(super) fn is_empty(&self) -> bool {
        self.resource_exhausted.is_none()
            && self.transient.is_none()
            && self.non_transient.is_none()
    }

    pub(super) fn has_only_transient(&self) -> bool {
        self.transient.is_some()
            && self.resource_exhausted.is_none()
            && self.non_transient.is_none()
    }

    fn into_error(self) -> Option<StoreError> {
        self.resource_exhausted
            .or(self.transient)
            .or(self.non_transient)
    }
}

/// Bounded exponential backoff + deterministic jitter state shared by read and existence-check
/// visibility-lag retries.
struct VisibilityRetry {
    deadline: Instant,
    delay: Duration,
    jitter_seed: u64,
    attempt: u64,
}

impl VisibilityRetry {
    fn start(config: &ReplicatedBlobStoreConfig, blob_id: &[u8]) -> Option<Self> {
        if config.replication_retry_budget.is_zero() {
            return None;
        }
        let budget = config
            .replication_retry_budget
            .min(MAX_REPLICATION_RETRY_BUDGET);
        let deadline = Instant::now().checked_add(budget)?;
        let delay = config
            .initial_retry_backoff
            .clamp(Duration::from_millis(5), MAX_RETRY_BACKOFF);
        let jitter_seed = u64::from(blob_id.first().copied().unwrap_or(0));
        Some(Self {
            deadline,
            delay,
            jitter_seed,
            attempt: 0,
        })
    }

    async fn sleep_next(&mut self, stats: &ReplicationStats) -> StoreResult<bool> {
        let now = Instant::now();
        if now >= self.deadline {
            return Ok(false);
        }
        let remaining = self.deadline.saturating_duration_since(now);
        // Deterministic per-blob + per-attempt jitter in [0ms, 7ms] avoids retry thundering herds.
        let jitter =
            Duration::from_millis(self.jitter_seed.wrapping_add(self.attempt.wrapping_mul(13)) % 8);
        let sleep_dur = self.delay.saturating_add(jitter).min(remaining);
        if sleep_dur.is_zero() {
            return Ok(false);
        }
        if let Some(rpc_rem) = crate::resilience::remaining_rpc_deadline()
            && rpc_rem <= sleep_dur
        {
            return Err(StoreError::DeadlineExceeded(
                "gRPC deadline insufficient for blob visibility retry backoff".to_string(),
            ));
        }
        tokio::time::sleep(sleep_dur).await;
        self.attempt = self.attempt.wrapping_add(1);
        stats.visibility_lag_retries.fetch_add(1, Ordering::Relaxed);
        self.delay = self.delay.saturating_mul(2).min(MAX_RETRY_BACKOFF);
        Ok(true)
    }
}

pub(super) async fn sleep_single_replica_retry_backoff() -> StoreResult<()> {
    if let Some(rpc_rem) = crate::resilience::remaining_rpc_deadline()
        && rpc_rem <= SINGLE_REPLICA_TRANSIENT_RETRY_BACKOFF
    {
        return Err(StoreError::DeadlineExceeded(
            "gRPC deadline insufficient for single-replica blob retry backoff".to_string(),
        ));
    }
    tokio::time::sleep(SINGLE_REPLICA_TRANSIENT_RETRY_BACKOFF).await;
    Ok(())
}

struct ReplicatedInner {
    local: Arc<dyn BlobStore>,
    peers: HashMap<String, Arc<dyn BlobStore>>,
    metadata: Arc<dyn MetadataStore>,
    cache: Mutex<ByteBoundedLruCache>,
    inflight: Mutex<InflightMap>,
    repairs_in_flight: Mutex<HashSet<Vec<u8>>>,
    fanouts_in_flight: Mutex<HashSet<(Vec<u8>, String)>>,
    bg_tasks: Arc<Semaphore>,
    spill_budget: Arc<Semaphore>,
    singleflight_fetch_timeout: Duration,
    config: ReplicatedBlobStoreConfig,
    stats: Arc<ReplicationStats>,
}

pub struct ReplicatedBlobStore {
    inner: Arc<ReplicatedInner>,
}

impl ReplicatedBlobStore {
    pub fn new(
        local: Arc<dyn BlobStore>,
        peers: Vec<Arc<dyn BlobStore>>,
        metadata: Arc<dyn MetadataStore>,
        config: ReplicatedBlobStoreConfig,
    ) -> Self {
        let local_loc = local.location_id().to_string();
        let mut peer_map = HashMap::new();
        for peer in peers {
            let loc = peer.location_id().to_string();
            if loc != local_loc {
                peer_map.insert(loc, peer);
            }
        }
        let spill_permits = usize::try_from(config.spill_budget_bytes / SPILL_PERMIT_QUANTUM_BYTES)
            .unwrap_or(usize::MAX)
            .min(Semaphore::MAX_PERMITS);
        Self {
            inner: Arc::new(ReplicatedInner {
                local,
                peers: peer_map,
                metadata,
                cache: Mutex::new(ByteBoundedLruCache::new(config.cache_capacity_bytes)),
                inflight: Mutex::new(HashMap::new()),
                repairs_in_flight: Mutex::new(HashSet::new()),
                fanouts_in_flight: Mutex::new(HashSet::new()),
                bg_tasks: Arc::new(Semaphore::new(DEFAULT_MAX_BACKGROUND_TASKS)),
                spill_budget: Arc::new(Semaphore::new(spill_permits)),
                singleflight_fetch_timeout: SINGLEFLIGHT_FETCH_TIMEOUT,
                config,
                stats: Arc::new(ReplicationStats::default()),
            }),
        }
    }

    pub fn stats(&self) -> &Arc<ReplicationStats> {
        &self.inner.stats
    }

    #[cfg(test)]
    fn with_singleflight_fetch_timeout(mut self, timeout: Duration) -> Self {
        Arc::get_mut(&mut self.inner)
            .expect("unique inner during test setup")
            .singleflight_fetch_timeout = timeout;
        self
    }

    async fn fetch_full_coalesced(
        &self,
        blob_id: &[u8],
        known_record: Option<&BlobRecord>,
    ) -> StoreResult<Option<Bytes>> {
        if crate::resilience::remaining_rpc_deadline().is_some_and(|r| r.is_zero()) {
            return Err(StoreError::DeadlineExceeded(
                "gRPC deadline expired before fetching replicated blob".to_string(),
            ));
        }
        let cacheable = match known_record {
            Some(record) => self.inner.can_cache_blob(blob_id, record.content_size),
            None => self.inner.config.cache_capacity_bytes > 0,
        };
        if cacheable
            && let Some(cached) = self
                .inner
                .cache
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .get(blob_id)
        {
            if let Some(record) = known_record {
                validate_full_blob_size(blob_id, &cached, record.content_size)?;
            }
            self.inner.stats.cache_hits.fetch_add(1, Ordering::Relaxed);
            return Ok(Some(cached));
        }

        let (mut rx, leader_task) = {
            let mut inflight = self
                .inner
                .inflight
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            if cacheable
                && let Some(cached) = self
                    .inner
                    .cache
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .get(blob_id)
            {
                if let Some(record) = known_record {
                    validate_full_blob_size(blob_id, &cached, record.content_size)?;
                }
                self.inner.stats.cache_hits.fetch_add(1, Ordering::Relaxed);
                return Ok(Some(cached));
            }
            if let Some(existing_rx) = inflight.get(blob_id) {
                if cacheable {
                    self.inner
                        .stats
                        .cache_misses
                        .fetch_add(1, Ordering::Relaxed);
                }
                self.inner
                    .stats
                    .singleflight_coalesced
                    .fetch_add(1, Ordering::Relaxed);
                (existing_rx.clone(), None)
            } else {
                if cacheable {
                    self.inner
                        .stats
                        .cache_misses
                        .fetch_add(1, Ordering::Relaxed);
                }
                let (tx, rx) = watch::channel(None);
                let blob_id_owned = blob_id.to_vec();
                inflight.insert(blob_id_owned.clone(), rx.clone());
                (rx, Some((tx, blob_id_owned)))
            }
        };

        if let Some((tx, blob_id_owned)) = leader_task {
            let inner = self.inner.clone();
            let record_owned = known_record.cloned();
            let metrics = crate::resilience::current_rpc_metrics();
            // Construct the guard after releasing `inflight` and before spawning so dropping
            // an unpolled task (or a spawn failure) still clears the inflight entry safely.
            let guard = InflightGuard {
                inner: inner.clone(),
                blob_id: blob_id_owned.clone(),
                tx: Some(tx),
            };
            // Run the leader fetch in a detached task (without inheriting a single caller's
            // tight deadline) so cancelling one caller's RPC future does not abort the download
            // for coalesced waiters; bound it by `singleflight_fetch_timeout()` so a stalled
            // backend cannot wedge the entry, and catch panics so waiters never stall or drop.
            tokio::spawn(async move {
                use futures::FutureExt as _;
                let timeout = inner.singleflight_fetch_timeout();
                let res = match std::panic::AssertUnwindSafe(tokio::time::timeout(
                    timeout,
                    inner.fetch_uncached(&blob_id_owned, record_owned.as_ref(), ReadSpan::Full),
                ))
                .catch_unwind()
                .await
                {
                    Ok(Ok(res)) => res,
                    Ok(Err(_)) => Err(StoreError::Unavailable(format!(
                        "singleflight blob fetch for {} timed out after {:?}",
                        hex::encode(&blob_id_owned),
                        timeout
                    ))),
                    Err(payload) => {
                        let panic_msg = crate::resilience::extract_panic_summary(payload.as_ref());
                        tracing::error!(
                            panic = %panic_msg,
                            "Singleflight blob fetch task panicked"
                        );
                        crate::resilience::record_panic_with_fallback(metrics.as_ref());
                        Err(StoreError::Backend(
                            "singleflight blob fetch task panicked".to_string(),
                        ))
                    }
                };
                guard.complete(res);
            });
        }

        crate::resilience::run_with_rpc_deadline("replicated blob singleflight wait", async {
            let _ = rx.wait_for(Option::is_some).await;
            let outcome = rx.borrow().clone();
            outcome.unwrap_or_else(|| {
                Err(StoreError::Unavailable(
                    "singleflight leader channel closed without publishing blob state".to_string(),
                ))
            })
        })
        .await
    }
}

enum LocalRead {
    Hit(Bytes),
    CleanMiss,
    Failed,
}

impl ReplicatedInner {
    fn singleflight_fetch_timeout(&self) -> Duration {
        self.singleflight_fetch_timeout.saturating_add(
            self.config
                .replication_retry_budget
                .min(MAX_REPLICATION_RETRY_BUDGET),
        )
    }

    fn can_cache_blob(&self, blob_id: &[u8], content_size: u64) -> bool {
        if self.config.cache_capacity_bytes == 0 || content_size > SMALL_BLOB_MAX_BYTES {
            return false;
        }
        usize::try_from(content_size).is_ok_and(|len| {
            entry_cost_bytes_for_len(blob_id.len(), len) <= self.config.cache_capacity_bytes
        })
    }

    fn insert_cache_if_small(&self, blob_id: &[u8], bytes: &Bytes) {
        if bytes.len() as u64 <= SMALL_BLOB_MAX_BYTES {
            self.cache
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .insert(blob_id, bytes.clone());
        }
    }

    pub(super) fn validate_full_integrity(
        &self,
        blob_id: &[u8],
        bytes: &Bytes,
        location: &str,
    ) -> StoreResult<()> {
        if let Some(verify) = &self.config.integrity_verifier
            && !verify(blob_id, bytes)
        {
            return Err(StoreError::Corruption(format!(
                "blob {} failed content integrity verification from {location}",
                hex::encode(blob_id)
            )));
        }
        Ok(())
    }

    async fn fetch_uncached(
        self: &Arc<Self>,
        blob_id: &[u8],
        known_record: Option<&BlobRecord>,
        span: ReadSpan,
    ) -> StoreResult<Option<Bytes>> {
        // Check the local regional store first. Transient or local-corruption failures fall back
        // to peers without triggering read-repair onto a degraded or corrupt local object.
        let mut errors = AttemptErrors::default();
        let local_clean_miss = match self
            .read_local(blob_id, known_record, span, &mut errors)
            .await?
        {
            LocalRead::Hit(bytes) => return Ok(Some(bytes)),
            LocalRead::CleanMiss => true,
            LocalRead::Failed => false,
        };
        let allow_read_repair = local_clean_miss;

        // Local returned 404 (or a transient/corruption error); consult MetadataStore to
        // distinguish genuine missing hashes from replication lag.
        let owned_record;
        let record = match known_record {
            Some(r) => r,
            None => {
                owned_record = self.metadata.get_global_blob_record(blob_id).await?;
                match &owned_record {
                    Some(r) => r,
                    // Unconfirmed hash: return None with zero retries.
                    None => return errors.into_error().map_or(Ok(None), Err),
                }
            }
        };

        if let Some(inline) = &record.inline_content {
            validate_full_blob_size(blob_id, inline, record.content_size)?;
            self.validate_full_integrity(blob_id, inline, "inline metadata")?;
            if matches!(span, ReadSpan::Full) {
                self.insert_cache_if_small(blob_id, inline);
            }
            return span.slice(inline).map(Some);
        }

        if let Some(bytes) = self
            .try_peer_fallback(blob_id, record, span, allow_read_repair, &mut errors)
            .await?
        {
            return Ok(Some(bytes));
        }

        if self.should_retry_single_replica_local(record, &errors) {
            sleep_single_replica_retry_backoff().await?;
            errors.clear();
            match self
                .read_local(blob_id, Some(record), span, &mut errors)
                .await?
            {
                LocalRead::Hit(bytes) => return Ok(Some(bytes)),
                LocalRead::CleanMiss | LocalRead::Failed => {}
            }
        } else if self.should_retry_single_replica_peer(record, local_clean_miss, &errors) {
            sleep_single_replica_retry_backoff().await?;
            errors.clear();
            if let Some(bytes) = self
                .try_peer_fallback(blob_id, record, span, allow_read_repair, &mut errors)
                .await?
            {
                return Ok(Some(bytes));
            }
        }

        // Optional bounded retry with backoff + jitter for object stores without
        // read-after-write consistency. Cloud Storage buckets need none, and lag between
        // buckets is handled by peer fallback above, so the default budget is zero. Skip retrying
        // when every failing attempt hit a non-transient error.
        if errors.should_skip_retry() {
            return errors.into_error().map_or(Ok(None), Err);
        }
        let Some(mut retry) = VisibilityRetry::start(&self.config, blob_id) else {
            return errors.into_error().map_or(Ok(None), Err);
        };
        while retry.sleep_next(&self.stats).await? {
            errors.clear();
            let allow_read_repair = match self
                .read_local(blob_id, Some(record), span, &mut errors)
                .await?
            {
                LocalRead::Hit(bytes) => return Ok(Some(bytes)),
                LocalRead::CleanMiss => true,
                LocalRead::Failed => false,
            };
            if let Some(bytes) = self
                .try_peer_fallback(blob_id, record, span, allow_read_repair, &mut errors)
                .await?
            {
                return Ok(Some(bytes));
            }
            if errors.should_skip_retry() {
                return errors.into_error().map_or(Ok(None), Err);
            }
        }

        errors.into_error().map_or(Ok(None), Err)
    }

    /// Reads `span` from the local store. Transient errors, and local corruption when peers are
    /// configured, are recorded in `errors` and reported as [`LocalRead::Failed`] so the caller
    /// can try peers without triggering read-repair onto a degraded or corrupt local object.
    async fn read_local(
        &self,
        blob_id: &[u8],
        known_record: Option<&BlobRecord>,
        span: ReadSpan,
        errors: &mut AttemptErrors,
    ) -> StoreResult<LocalRead> {
        if crate::resilience::remaining_rpc_deadline().is_some_and(|r| r.is_zero()) {
            return Err(StoreError::DeadlineExceeded(
                "gRPC deadline expired before local blob read".to_string(),
            ));
        }
        match span
            .read_from(self.local.as_ref(), blob_id, known_record)
            .await
        {
            Ok(Some(bytes)) => {
                if let Some(record) = known_record
                    && let Err(err) = span.validate_size(blob_id, &bytes, record)
                {
                    self.stats.local_corruption.fetch_add(1, Ordering::Relaxed);
                    if !self.peers.is_empty() {
                        warn!(
                            "Local blob read returned corrupt size for {}, trying peers: {}",
                            hex::encode(blob_id),
                            err
                        );
                        errors.record(err);
                        return Ok(LocalRead::Failed);
                    }
                    return Err(err);
                }
                if matches!(span, ReadSpan::Full)
                    && let Err(err) =
                        self.validate_full_integrity(blob_id, &bytes, self.local.location_id())
                {
                    self.stats.local_corruption.fetch_add(1, Ordering::Relaxed);
                    if !self.peers.is_empty() {
                        warn!(
                            "Local blob read failed integrity verification for {}, trying peers: {}",
                            hex::encode(blob_id),
                            err
                        );
                        errors.record(err);
                        return Ok(LocalRead::Failed);
                    }
                    return Err(err);
                }
                self.stats.local_hits.fetch_add(1, Ordering::Relaxed);
                if matches!(span, ReadSpan::Full) {
                    self.insert_cache_if_small(blob_id, &bytes);
                }
                Ok(LocalRead::Hit(bytes))
            }
            Ok(None) => Ok(LocalRead::CleanMiss),
            Err(err @ StoreError::DeadlineExceeded(_)) => Err(err),
            Err(err) if is_transient(&err) => {
                warn!(
                    "Local blob read failed for {}, trying peers: {}",
                    hex::encode(blob_id),
                    err
                );
                errors.record(err);
                Ok(LocalRead::Failed)
            }
            Err(StoreError::OutOfRange(msg)) => {
                let Some(record) = known_record else {
                    return Err(StoreError::OutOfRange(msg));
                };
                self.stats.local_corruption.fetch_add(1, Ordering::Relaxed);
                let err = StoreError::Corruption(format!(
                    "blob {} truncated in {} before expected size {}: {msg}",
                    hex::encode(blob_id),
                    self.local.location_id(),
                    record.content_size
                ));
                if !self.peers.is_empty() {
                    warn!(
                        "Local blob read detected truncation for {}, trying peers: {}",
                        hex::encode(blob_id),
                        err
                    );
                    errors.record(err);
                    return Ok(LocalRead::Failed);
                }
                Err(err)
            }
            Err(err @ StoreError::Corruption(_)) => {
                self.stats.local_corruption.fetch_add(1, Ordering::Relaxed);
                if !self.peers.is_empty() {
                    warn!(
                        "Local blob read detected corruption for {}, trying peers: {}",
                        hex::encode(blob_id),
                        err
                    );
                    errors.record(err);
                    Ok(LocalRead::Failed)
                } else {
                    Err(err)
                }
            }
            Err(err) => Err(err),
        }
    }

    fn peer_candidate_locations<'a>(&self, record: &'a BlobRecord) -> Vec<&'a str> {
        let local_loc = self.local.location_id();
        let mut candidate_locations: Vec<&str> = Vec::new();
        if let Some(primary) = record.primary_location.as_deref()
            && primary != local_loc
        {
            candidate_locations.push(primary);
        }
        for loc in &record.replicated_locations {
            if loc != local_loc && !candidate_locations.contains(&loc.as_str()) {
                candidate_locations.push(loc.as_str());
            }
        }
        candidate_locations
    }

    fn configured_peer_candidate_count(&self, record: &BlobRecord) -> usize {
        self.peer_candidate_locations(record)
            .into_iter()
            .filter(|loc| self.peers.contains_key(*loc))
            .count()
    }

    /// Returns `true` when peers are configured (so wrapped Cloud Storage clients suppress SDK
    /// initial read retries), `replication_retry_budget` is zero, this `BlobRecord` lists no
    /// configured peer replica to fail over to, and the local attempt failed strictly with a
    /// transient `StoreError::Unavailable`.
    pub(super) fn should_retry_single_replica_local(
        &self,
        record: &BlobRecord,
        errors: &AttemptErrors,
    ) -> bool {
        !self.peers.is_empty()
            && self.config.replication_retry_budget.is_zero()
            && self.configured_peer_candidate_count(record) == 0
            && errors.has_only_transient()
    }

    /// Symmetric single-replica retry for peer-only reads: returns `true` when peers are
    /// configured (so wrapped peer Cloud Storage clients also suppress SDK initial read retries),
    /// `replication_retry_budget` is zero, the local read cleanly missed (`404`, not an error),
    /// this `BlobRecord` lists exactly one configured peer replica, and that sole peer failed
    /// strictly with a transient `StoreError::Unavailable`.
    pub(super) fn should_retry_single_replica_peer(
        &self,
        record: &BlobRecord,
        local_clean_miss: bool,
        errors: &AttemptErrors,
    ) -> bool {
        !self.peers.is_empty()
            && self.config.replication_retry_budget.is_zero()
            && local_clean_miss
            && self.configured_peer_candidate_count(record) == 1
            && errors.has_only_transient()
    }

    async fn try_peer_fallback(
        self: &Arc<Self>,
        blob_id: &[u8],
        record: &BlobRecord,
        span: ReadSpan,
        allow_read_repair: bool,
        errors: &mut AttemptErrors,
    ) -> StoreResult<Option<Bytes>> {
        // When no peers are configured or listed on the record, skip the deadline check so a
        // completed local miss or error is preserved rather than masked as a peer timeout; any
        // subsequent `VisibilityRetry` still checks `remaining_rpc_deadline()` before sleeping.
        if self.peers.is_empty() {
            return Ok(None);
        }

        for loc in self.peer_candidate_locations(record) {
            if crate::resilience::remaining_rpc_deadline().is_some_and(|r| r.is_zero()) {
                return Err(StoreError::DeadlineExceeded(
                    "gRPC deadline expired during peer blob fallback".to_string(),
                ));
            }
            let Some(peer_store) = self.peers.get(loc) else {
                warn!(
                    "BlobRecord for {} lists peer location '{}' not configured in ReplicatedBlobStore",
                    hex::encode(blob_id),
                    loc
                );
                continue;
            };
            match span
                .read_from(peer_store.as_ref(), blob_id, Some(record))
                .await
            {
                Ok(Some(bytes)) => {
                    if let Err(err) = span.validate_size(blob_id, &bytes, record) {
                        warn!(
                            "Peer blob fallback from {} returned corrupt size for {}: {}",
                            loc,
                            hex::encode(blob_id),
                            err
                        );
                        errors.record(err);
                        continue;
                    }
                    if matches!(span, ReadSpan::Full)
                        && let Err(err) = self.validate_full_integrity(blob_id, &bytes, loc)
                    {
                        warn!(
                            "Peer blob fallback from {} failed integrity verification for {}: {}",
                            loc,
                            hex::encode(blob_id),
                            err
                        );
                        errors.record(err);
                        continue;
                    }
                    self.stats.origin_fallbacks.fetch_add(1, Ordering::Relaxed);
                    if matches!(span, ReadSpan::Full) {
                        self.insert_cache_if_small(blob_id, &bytes);
                        if allow_read_repair {
                            self.spawn_read_repair(blob_id.to_vec(), bytes.clone());
                        }
                    }
                    return Ok(Some(bytes));
                }
                Ok(None) => continue,
                Err(err @ StoreError::DeadlineExceeded(_)) => return Err(err),
                Err(StoreError::OutOfRange(msg)) => {
                    let err = StoreError::Corruption(format!(
                        "blob {} truncated in {} before expected size {}: {msg}",
                        hex::encode(blob_id),
                        loc,
                        record.content_size
                    ));
                    warn!(
                        "Peer blob fallback from {} detected truncation for {}: {}",
                        loc,
                        hex::encode(blob_id),
                        err
                    );
                    errors.record(err);
                }
                Err(err) => {
                    let is_resource_exhausted = matches!(err, StoreError::ResourceExhausted(_));
                    warn!(
                        "Peer blob fallback from {} failed for {}: {}",
                        loc,
                        hex::encode(blob_id),
                        err
                    );
                    errors.record(err);
                    if is_resource_exhausted {
                        break;
                    }
                }
            }
        }

        Ok(None)
    }
}
