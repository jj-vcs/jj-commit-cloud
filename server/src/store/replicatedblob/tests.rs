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

use async_trait::async_trait;

use super::repair::{FanoutGuard, RepairGuard};
use super::*;
use crate::store::{MemoryBlobStore, MemoryMetadataStore};

#[test]
fn lru_cache_bounds_tiny_blobs_and_compacts_order_on_repeated_inserts() {
    let key_len = 20usize;
    let single_empty_cost = entry_cost_bytes(&[0u8; 20], &Bytes::new());
    let capacity = single_empty_cost * 4;
    let mut cache = ByteBoundedLruCache::new(capacity);

    // Inserting hundreds of 0-byte blobs must stay bounded by capacity / entry_cost.
    for i in 0..200u16 {
        let mut key = vec![0u8; key_len];
        key[0] = (i >> 8) as u8;
        key[1] = (i & 0xff) as u8;
        cache.insert(&key, Bytes::new());
        assert!(cache.used_bytes <= capacity);
        assert!(cache.entries.len() <= 4);
    }
    assert_eq!(cache.entries.len(), 4);
    assert_eq!(cache.used_bytes, capacity);

    // Repeatedly re-inserting the same key without calling get() compacts order.
    let hot_key = vec![0xaa; key_len];
    for _ in 0..250 {
        cache.insert(&hot_key, Bytes::from_static(b"x"));
    }
    assert!(
        cache.order.len() <= cache.entries.len().saturating_mul(4).max(64),
        "order deque grew unbounded on insert: {}",
        cache.order.len()
    );
    let expected_used: usize = cache
        .entries
        .iter()
        .map(|(k, (v, _))| entry_cost_bytes(k, v))
        .sum();
    assert_eq!(cache.used_bytes, expected_used);
}

#[tokio::test]
async fn spawn_read_repair_skips_when_background_semaphore_is_exhausted() {
    let local: Arc<dyn BlobStore> = Arc::new(MemoryBlobStore::with_location("gs://local"));
    let metadata: Arc<dyn MetadataStore> = Arc::new(MemoryMetadataStore::new());
    let repl = ReplicatedBlobStore::new(
        local.clone(),
        vec![],
        metadata,
        ReplicatedBlobStoreConfig::default(),
    );

    let held_permits = repl
        .inner
        .bg_tasks
        .clone()
        .acquire_many_owned(DEFAULT_MAX_BACKGROUND_TASKS as u32)
        .await
        .unwrap();

    let blob_id = vec![0x42; 20];
    repl.inner
        .spawn_read_repair(blob_id.clone(), Bytes::from_static(b"repair payload"));

    // Neither repairs_in_flight nor the local store should be touched while saturated.
    assert!(repl.inner.repairs_in_flight.lock().unwrap().is_empty());
    assert_eq!(local.get_blob(&blob_id).await.unwrap(), None);

    drop(held_permits);
}

#[test]
fn lru_contains_key_does_not_mutate_recency() {
    let key_a = vec![0x01; 20];
    let key_b = vec![0x02; 20];
    let key_c = vec![0x03; 20];
    let val = Bytes::from_static(b"payload!");
    let cost = entry_cost_bytes(&key_a, &val);
    let mut cache = ByteBoundedLruCache::new(cost * 2);

    cache.insert(&key_a, val.clone());
    cache.insert(&key_b, val.clone());
    let order_len_before = cache.order.len();
    let tick_before = cache.tick;

    // Probing `key_a` via `contains_key` must not refresh its recency or mutate order/tick.
    assert!(cache.contains_key(&key_a));
    assert!(!cache.contains_key(&key_c));
    assert_eq!(cache.order.len(), order_len_before);
    assert_eq!(cache.tick, tick_before);

    // Inserting `key_c` must evict `key_a` (still the oldest), keeping `key_b`.
    cache.insert(&key_c, val);
    assert!(!cache.contains_key(&key_a));
    assert!(cache.contains_key(&key_b));
    assert!(cache.contains_key(&key_c));
}

struct ScriptedBlobStore {
    location: String,
    inner: MemoryBlobStore,
    delay_put: Duration,
    put_calls: AtomicU64,
    full_read_calls: AtomicU64,
    range_read_calls: AtomicU64,
    record_read_calls: AtomicU64,
    has_blob_calls: AtomicU64,
    fail_next_reads: Mutex<VecDeque<StoreError>>,
    fail_reads_after: Mutex<Option<StoreError>>,
    miss_first_n_reads: AtomicU64,
    read_started: Option<Arc<tokio::sync::Notify>>,
    read_gate: Option<watch::Receiver<bool>>,
    panic_on_read: std::sync::atomic::AtomicBool,
}

impl ScriptedBlobStore {
    fn new(location: &str) -> Self {
        Self {
            location: location.to_string(),
            inner: MemoryBlobStore::with_location(location),
            delay_put: Duration::ZERO,
            put_calls: AtomicU64::new(0),
            full_read_calls: AtomicU64::new(0),
            range_read_calls: AtomicU64::new(0),
            record_read_calls: AtomicU64::new(0),
            has_blob_calls: AtomicU64::new(0),
            fail_next_reads: Mutex::new(VecDeque::new()),
            fail_reads_after: Mutex::new(None),
            miss_first_n_reads: AtomicU64::new(0),
            read_started: None,
            read_gate: None,
            panic_on_read: std::sync::atomic::AtomicBool::new(false),
        }
    }

    fn fail_next_read(&self, err: StoreError) {
        self.fail_next_reads.lock().unwrap().push_back(err);
    }

    fn reset_read_counts(&self) {
        self.full_read_calls.store(0, Ordering::SeqCst);
        self.range_read_calls.store(0, Ordering::SeqCst);
        self.record_read_calls.store(0, Ordering::SeqCst);
        self.has_blob_calls.store(0, Ordering::SeqCst);
    }

    fn total_read_attempts(&self) -> u64 {
        self.full_read_calls.load(Ordering::SeqCst)
            + self.range_read_calls.load(Ordering::SeqCst)
            + self.has_blob_calls.load(Ordering::SeqCst)
    }

    fn consume_miss(&self) -> bool {
        let remaining = self.miss_first_n_reads.load(Ordering::SeqCst);
        remaining > 0
            && self
                .miss_first_n_reads
                .compare_exchange(remaining, remaining - 1, Ordering::SeqCst, Ordering::SeqCst)
                .is_ok()
    }
}

#[async_trait]
impl BlobStore for ScriptedBlobStore {
    fn location_id(&self) -> &str {
        &self.location
    }

    async fn put_blob(&self, blob_id: &[u8], data: Bytes) -> StoreResult<()> {
        self.put_calls.fetch_add(1, Ordering::SeqCst);
        if !self.delay_put.is_zero() {
            tokio::time::sleep(self.delay_put).await;
        }
        self.inner.put_blob(blob_id, data).await
    }

    async fn get_blob(&self, blob_id: &[u8]) -> StoreResult<Option<Bytes>> {
        self.full_read_calls.fetch_add(1, Ordering::SeqCst);
        if let Some(notify) = &self.read_started {
            notify.notify_one();
        }
        if let Some(gate) = &self.read_gate {
            let mut rx = gate.clone();
            let _ = rx.wait_for(|&open| open).await;
        }
        if self.panic_on_read.load(Ordering::SeqCst) {
            panic!("secret singleflight fetch panic");
        }
        if let Some(err) = self.fail_next_reads.lock().unwrap().pop_front() {
            return Err(err);
        }
        if let Some(err) = self.fail_reads_after.lock().unwrap().clone() {
            return Err(err);
        }
        if self.consume_miss() {
            return Ok(None);
        }
        self.inner.get_blob(blob_id).await
    }

    async fn get_blob_range(
        &self,
        blob_id: &[u8],
        offset: u64,
        length: Option<u64>,
    ) -> StoreResult<Option<Bytes>> {
        self.range_read_calls.fetch_add(1, Ordering::SeqCst);
        if let Some(err) = self.fail_next_reads.lock().unwrap().pop_front() {
            return Err(err);
        }
        if let Some(err) = self.fail_reads_after.lock().unwrap().clone() {
            return Err(err);
        }
        if self.consume_miss() {
            return Ok(None);
        }
        self.inner.get_blob_range(blob_id, offset, length).await
    }

    async fn get_blob_range_with_record(
        &self,
        record: &BlobRecord,
        offset: u64,
        length: Option<u64>,
    ) -> StoreResult<Option<Bytes>> {
        self.record_read_calls.fetch_add(1, Ordering::SeqCst);
        if offset == 0 && matches!(length, None | Some(0)) {
            self.get_blob(&record.blob_id).await
        } else {
            self.get_blob_range(&record.blob_id, offset, length).await
        }
    }

    async fn has_blob(&self, blob_id: &[u8]) -> StoreResult<bool> {
        self.has_blob_calls.fetch_add(1, Ordering::SeqCst);
        if let Some(err) = self.fail_next_reads.lock().unwrap().pop_front() {
            return Err(err);
        }
        if let Some(err) = self.fail_reads_after.lock().unwrap().clone() {
            return Err(err);
        }
        if self.consume_miss() {
            return Ok(false);
        }
        self.inner.has_blob(blob_id).await
    }
}

#[tokio::test]
async fn retry_loop_handles_extreme_budget_and_backoff_without_overflow() {
    let local = Arc::new(ScriptedBlobStore::new("gs://local"));
    let metadata: Arc<dyn MetadataStore> = Arc::new(MemoryMetadataStore::new());
    metadata.register_project("proj", None).await.unwrap();

    let blob_id = vec![0x91; 20];
    let payload = Bytes::from_static(b"becomes visible after first retry");
    local.put_blob(&blob_id, payload.clone()).await.unwrap();
    local.miss_first_n_reads.store(1, Ordering::SeqCst);
    metadata
        .put_blob_record(
            "proj",
            &BlobRecord {
                blob_id: blob_id.clone(),
                content_size: payload.len() as u64,
                inline_content: None,
                primary_location: Some("gs://local".to_string()),
                replicated_locations: vec!["gs://local".to_string()],
            },
        )
        .await
        .unwrap();

    let repl = ReplicatedBlobStore::new(
        local,
        vec![],
        metadata,
        ReplicatedBlobStoreConfig {
            cache_capacity_bytes: 0,
            replication_retry_budget: Duration::from_millis(u64::MAX),
            initial_retry_backoff: Duration::MAX,
            async_write_fanout: false,
            ..ReplicatedBlobStoreConfig::default()
        },
    );

    let got = repl.get_blob(&blob_id).await.unwrap();
    assert_eq!(got, Some(payload));
    assert_eq!(
        repl.stats().visibility_lag_retries.load(Ordering::Relaxed),
        1
    );
}

#[tokio::test]
async fn has_blob_checks_cache_and_falls_back_to_peers() {
    let local = Arc::new(ScriptedBlobStore::new("gs://local"));
    let peer = Arc::new(ScriptedBlobStore::new("gs://peer"));
    let metadata: Arc<dyn MetadataStore> = Arc::new(MemoryMetadataStore::new());
    metadata.register_project("proj", None).await.unwrap();

    let peer_only_id = vec![0x55; 20];
    let payload = Bytes::from_static(b"peer-only blob");
    peer.put_blob(&peer_only_id, payload.clone()).await.unwrap();
    metadata
        .put_blob_record(
            "proj",
            &BlobRecord {
                blob_id: peer_only_id.clone(),
                content_size: payload.len() as u64,
                inline_content: None,
                primary_location: Some("gs://peer".to_string()),
                replicated_locations: vec!["gs://peer".to_string()],
            },
        )
        .await
        .unwrap();

    let repl = ReplicatedBlobStore::new(
        local.clone(),
        vec![peer],
        metadata,
        ReplicatedBlobStoreConfig {
            cache_capacity_bytes: 64 * 1024,
            ..ReplicatedBlobStoreConfig::default()
        },
    );

    // Missing locally, present in configured peer listed in metadata.
    assert!(repl.has_blob(&peer_only_id).await.unwrap());
    assert!(!repl.has_blob(&[0x66; 20]).await.unwrap());

    // Populate cache via local read, then break local reads: cached has_blob still succeeds.
    let cached_id = vec![0x77; 20];
    local
        .put_blob(&cached_id, Bytes::from_static(b"cached bytes"))
        .await
        .unwrap();
    assert!(repl.get_blob(&cached_id).await.unwrap().is_some());
    *local.fail_reads_after.lock().unwrap() = Some(StoreError::Backend(
        "local must not be hit on cache hit".into(),
    ));
    assert!(repl.has_blob(&cached_id).await.unwrap());
}

#[tokio::test]
async fn get_blob_range_serves_warm_cache_without_querying_metadata() {
    let local = Arc::new(ScriptedBlobStore::new("gs://local"));
    let metadata: Arc<dyn MetadataStore> = Arc::new(MemoryMetadataStore::new());

    let blob_id = vec![0x88; 20];
    let payload = Bytes::from_static(b"0123456789abcdef");
    local.put_blob(&blob_id, payload).await.unwrap();

    let repl = ReplicatedBlobStore::new(
        local.clone(),
        vec![],
        metadata,
        ReplicatedBlobStoreConfig {
            cache_capacity_bytes: 64 * 1024,
            ..ReplicatedBlobStoreConfig::default()
        },
    );
    // Warm the cache (note: no BlobRecord exists in metadata).
    assert!(repl.get_blob(&blob_id).await.unwrap().is_some());
    // Break local reads so any fallback past the cache would fail.
    *local.fail_reads_after.lock().unwrap() = Some(StoreError::Backend(
        "local must not be hit on cache hit".into(),
    ));

    let slice = repl
        .get_blob_range(&blob_id, 4, Some(6))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(slice.as_ref(), b"456789");
    assert_eq!(repl.stats().cache_hits.load(Ordering::Relaxed), 1);
}

#[tokio::test]
async fn spawn_write_fanout_deduplicates_concurrent_blob_location_uploads() {
    let local: Arc<dyn BlobStore> = Arc::new(MemoryBlobStore::with_location("gs://local"));
    let mut slow_peer = ScriptedBlobStore::new("gs://peer-slow");
    slow_peer.delay_put = Duration::from_millis(80);
    let slow_peer = Arc::new(slow_peer);
    let metadata: Arc<dyn MetadataStore> = Arc::new(MemoryMetadataStore::new());
    metadata.register_project("proj", None).await.unwrap();

    let blob_id = vec![0x99; 20];
    let payload = Bytes::from_static(b"fanout dedupe payload");
    metadata
        .put_blob_record(
            "proj",
            &BlobRecord {
                blob_id: blob_id.clone(),
                content_size: payload.len() as u64,
                inline_content: None,
                primary_location: Some("gs://local".to_string()),
                replicated_locations: vec!["gs://local".to_string()],
            },
        )
        .await
        .unwrap();

    let repl = ReplicatedBlobStore::new(
        local,
        vec![slow_peer.clone()],
        metadata,
        ReplicatedBlobStoreConfig {
            async_write_fanout: true,
            ..ReplicatedBlobStoreConfig::default()
        },
    );

    for _ in 0..5 {
        repl.notify_blob_published(&blob_id, payload.clone()).await;
    }

    let deadline = Instant::now() + Duration::from_secs(5);
    while !repl.inner.fanouts_in_flight.lock().unwrap().is_empty() {
        assert!(
            Instant::now() < deadline,
            "timed out waiting for fan-out task to finish"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(slow_peer.put_calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn get_blob_range_with_record_inline_short_circuits_and_validates_size() {
    let local = Arc::new(ScriptedBlobStore::new("gs://local"));
    *local.fail_reads_after.lock().unwrap() = Some(StoreError::Backend(
        "inline records must not touch object store".into(),
    ));
    let metadata: Arc<dyn MetadataStore> = Arc::new(MemoryMetadataStore::new());
    let repl = ReplicatedBlobStore::new(
        local,
        vec![],
        metadata,
        ReplicatedBlobStoreConfig::default(),
    );

    let empty_inline = BlobRecord {
        blob_id: vec![0xa1; 20],
        content_size: 0,
        inline_content: Some(Bytes::new()),
        primary_location: None,
        replicated_locations: vec![],
    };
    assert_eq!(
        repl.get_blob_range_with_record(&empty_inline, 0, None)
            .await
            .unwrap(),
        Some(Bytes::new())
    );
    assert!(matches!(
        repl.get_blob_range_with_record(&empty_inline, 1, None)
            .await,
        Err(StoreError::OutOfRange(_))
    ));

    let payload = Bytes::from_static(b"inline bytes");
    let inline_rec = BlobRecord {
        blob_id: vec![0xa2; 20],
        content_size: payload.len() as u64,
        inline_content: Some(payload.clone()),
        primary_location: None,
        replicated_locations: vec![],
    };
    assert_eq!(
        repl.get_blob_range_with_record(&inline_rec, 0, Some(6))
            .await
            .unwrap(),
        Some(Bytes::from_static(b"inline"))
    );
    assert_eq!(
        repl.get_blob_range_with_record(&inline_rec, payload.len() as u64, None)
            .await
            .unwrap(),
        Some(Bytes::new())
    );
    assert!(matches!(
        repl.get_blob_range_with_record(&inline_rec, payload.len() as u64 + 1, None)
            .await,
        Err(StoreError::OutOfRange(_))
    ));

    let corrupt_inline = BlobRecord {
        blob_id: vec![0xa3; 20],
        content_size: 99,
        inline_content: Some(Bytes::from_static(b"short")),
        primary_location: None,
        replicated_locations: vec![],
    };
    assert!(matches!(
        repl.get_blob_range_with_record(&corrupt_inline, 0, None)
            .await,
        Err(StoreError::Corruption(_))
    ));
}

#[tokio::test]
async fn get_blob_range_with_record_non_inline_empty_blob_checks_storage_and_repairs() {
    let local = Arc::new(ScriptedBlobStore::new("gs://local"));
    let peer = Arc::new(ScriptedBlobStore::new("gs://peer"));
    let metadata: Arc<dyn MetadataStore> = Arc::new(MemoryMetadataStore::new());
    metadata.register_project("proj", None).await.unwrap();

    let blob_id = vec![0xb1; 20];
    let record = BlobRecord {
        blob_id: blob_id.clone(),
        content_size: 0,
        inline_content: None,
        primary_location: Some("gs://peer".to_string()),
        replicated_locations: vec!["gs://peer".to_string()],
    };
    metadata.put_blob_record("proj", &record).await.unwrap();

    let repl = ReplicatedBlobStore::new(
        local.clone(),
        vec![peer.clone()],
        metadata.clone(),
        ReplicatedBlobStoreConfig {
            cache_capacity_bytes: 64 * 1024,
            ..ReplicatedBlobStoreConfig::default()
        },
    );

    // Missing across local and peer must return Ok(None), never Ok(Some(empty)).
    assert_eq!(
        repl.get_blob_range_with_record(&record, 0, None)
            .await
            .unwrap(),
        None
    );
    assert_eq!(
        repl.get_blob_range_with_record(&record, 0, Some(16))
            .await
            .unwrap(),
        None
    );

    // Backend errors on local or peer propagate rather than succeeding with empty bytes.
    *local.fail_reads_after.lock().unwrap() =
        Some(StoreError::PermissionDenied("local denied".into()));
    assert!(matches!(
        repl.get_blob_range_with_record(&record, 0, None).await,
        Err(StoreError::PermissionDenied(_))
    ));
    *local.fail_reads_after.lock().unwrap() = Some(StoreError::Unavailable("local down".into()));
    assert!(matches!(
        repl.get_blob_range_with_record(&record, 0, None).await,
        Err(StoreError::Unavailable(_))
    ));
    *local.fail_reads_after.lock().unwrap() = None;

    *peer.fail_reads_after.lock().unwrap() =
        Some(StoreError::PermissionDenied("peer denied".into()));
    assert!(matches!(
        repl.get_blob_range_with_record(&record, 0, None).await,
        Err(StoreError::PermissionDenied(_))
    ));
    *peer.fail_reads_after.lock().unwrap() = None;

    // Present only on peer: falls back to peer, caches, and triggers read-repair into local.
    peer.put_blob(&blob_id, Bytes::new()).await.unwrap();
    assert_eq!(
        repl.get_blob_range_with_record(&record, 0, None)
            .await
            .unwrap(),
        Some(Bytes::new())
    );
    assert_eq!(repl.stats().origin_fallbacks.load(Ordering::Relaxed), 1);

    let deadline = Instant::now() + Duration::from_secs(5);
    while repl.stats().read_repairs_completed.load(Ordering::Relaxed) < 1 {
        assert!(
            Instant::now() < deadline,
            "timed out waiting for 0-byte blob read-repair"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(local.get_blob(&blob_id).await.unwrap(), Some(Bytes::new()));
    let updated = metadata
        .get_global_blob_record(&blob_id)
        .await
        .unwrap()
        .unwrap();
    assert!(
        updated
            .replicated_locations
            .contains(&"gs://local".to_string())
    );

    // Cached 0-byte blob is served from cache even if backends fail.
    *local.fail_reads_after.lock().unwrap() = Some(StoreError::Backend("should hit cache".into()));
    *peer.fail_reads_after.lock().unwrap() = Some(StoreError::Backend("should hit cache".into()));
    assert_eq!(
        repl.get_blob_range_with_record(&record, 0, Some(8))
            .await
            .unwrap(),
        Some(Bytes::new())
    );
    assert_eq!(repl.stats().cache_hits.load(Ordering::Relaxed), 1);
}

#[tokio::test]
async fn get_blob_range_with_record_eof_verifies_existence_and_propagates_errors() {
    let local = Arc::new(ScriptedBlobStore::new("gs://local"));
    let peer = Arc::new(ScriptedBlobStore::new("gs://peer"));
    // Leave MetadataStore empty so peer checks prove `verify_eof_with_record` uses `record`
    // directly without re-querying MetadataStore.
    let metadata: Arc<dyn MetadataStore> = Arc::new(MemoryMetadataStore::new());

    let blob_id = vec![0xc1; 20];
    let payload = Bytes::from_static(b"hello eof existence check");
    let len = payload.len() as u64;
    let record = BlobRecord {
        blob_id: blob_id.clone(),
        content_size: len,
        inline_content: None,
        primary_location: Some("gs://peer".to_string()),
        replicated_locations: vec!["gs://peer".to_string()],
    };

    let repl = ReplicatedBlobStore::new(
        local.clone(),
        vec![peer.clone()],
        metadata,
        ReplicatedBlobStoreConfig {
            cache_capacity_bytes: 64 * 1024,
            ..ReplicatedBlobStoreConfig::default()
        },
    );

    // Missing across local and peer returns Ok(None).
    assert_eq!(
        repl.get_blob_range_with_record(&record, len, None)
            .await
            .unwrap(),
        None
    );
    assert_eq!(
        repl.get_blob_range_with_record(&record, len, Some(8))
            .await
            .unwrap(),
        None
    );

    // Backend errors propagate from local and peers.
    *local.fail_reads_after.lock().unwrap() =
        Some(StoreError::PermissionDenied("local denied".into()));
    assert!(matches!(
        repl.get_blob_range_with_record(&record, len, None).await,
        Err(StoreError::PermissionDenied(_))
    ));
    *local.fail_reads_after.lock().unwrap() = Some(StoreError::Unavailable("local down".into()));
    assert!(matches!(
        repl.get_blob_range_with_record(&record, len, None).await,
        Err(StoreError::Unavailable(_))
    ));
    *local.fail_reads_after.lock().unwrap() = None;

    *peer.fail_reads_after.lock().unwrap() =
        Some(StoreError::PermissionDenied("peer denied".into()));
    assert!(matches!(
        repl.get_blob_range_with_record(&record, len, None).await,
        Err(StoreError::PermissionDenied(_))
    ));
    *peer.fail_reads_after.lock().unwrap() = None;

    // Present only on peer: returns Ok(Some(empty)) using `record` peers without metadata,
    // including when local returns a transient Unavailable error.
    peer.put_blob(&blob_id, payload.clone()).await.unwrap();
    assert_eq!(
        repl.get_blob_range_with_record(&record, len, None)
            .await
            .unwrap(),
        Some(Bytes::new())
    );
    *local.fail_reads_after.lock().unwrap() =
        Some(StoreError::Unavailable("transient local error".into()));
    assert_eq!(
        repl.get_blob_range_with_record(&record, len, Some(4))
            .await
            .unwrap(),
        Some(Bytes::new())
    );
    *local.fail_reads_after.lock().unwrap() = None;

    // Present locally: succeeds even if peer fails.
    local.put_blob(&blob_id, payload.clone()).await.unwrap();
    *peer.fail_reads_after.lock().unwrap() =
        Some(StoreError::PermissionDenied("peer unreachable".into()));
    assert_eq!(
        repl.get_blob_range_with_record(&record, len, None)
            .await
            .unwrap(),
        Some(Bytes::new())
    );

    // Present in cache: succeeds even if both local and peer fail.
    assert_eq!(repl.get_blob(&blob_id).await.unwrap(), Some(payload));
    *local.fail_reads_after.lock().unwrap() = Some(StoreError::Backend(
        "local must not be hit on cache hit".into(),
    ));
    assert_eq!(
        repl.get_blob_range_with_record(&record, len, None)
            .await
            .unwrap(),
        Some(Bytes::new())
    );
}

#[tokio::test]
async fn corrupt_local_and_peer_blobs_are_rejected_without_caching_or_read_repair() {
    let local = Arc::new(ScriptedBlobStore::new("gs://local"));
    let peer = Arc::new(ScriptedBlobStore::new("gs://peer"));
    let metadata: Arc<dyn MetadataStore> = Arc::new(MemoryMetadataStore::new());
    metadata.register_project("proj", None).await.unwrap();

    let repl = ReplicatedBlobStore::new(
        local.clone(),
        vec![peer.clone()],
        metadata.clone(),
        ReplicatedBlobStoreConfig {
            cache_capacity_bytes: 64 * 1024,
            ..ReplicatedBlobStoreConfig::default()
        },
    );

    // Peer holds a truncated small blob: must return Corruption, must not cache or repair.
    let peer_trunc_id = vec![0xd1; 20];
    peer.put_blob(&peer_trunc_id, Bytes::from_static(b"short"))
        .await
        .unwrap();
    let peer_trunc_rec = BlobRecord {
        blob_id: peer_trunc_id.clone(),
        content_size: 32,
        inline_content: None,
        primary_location: Some("gs://peer".to_string()),
        replicated_locations: vec!["gs://peer".to_string()],
    };
    metadata
        .put_blob_record("proj", &peer_trunc_rec)
        .await
        .unwrap();

    assert!(matches!(
        repl.get_blob_range_with_record(&peer_trunc_rec, 0, None)
            .await,
        Err(StoreError::Corruption(_))
    ));
    assert!(
        !repl
            .inner
            .cache
            .lock()
            .unwrap()
            .contains_key(&peer_trunc_id),
        "corrupt peer blob must not populate cache"
    );
    tokio::time::sleep(Duration::from_millis(30)).await;
    assert_eq!(
        local.put_calls.load(Ordering::SeqCst),
        0,
        "corrupt peer blob must not trigger read-repair"
    );

    // Local holds an oversized small blob: must return Corruption without caching.
    let local_over_id = vec![0xd2; 20];
    local
        .put_blob(
            &local_over_id,
            Bytes::from_static(b"way too many bytes here"),
        )
        .await
        .unwrap();
    let local_over_rec = BlobRecord {
        blob_id: local_over_id.clone(),
        content_size: 4,
        inline_content: None,
        primary_location: Some("gs://local".to_string()),
        replicated_locations: vec!["gs://local".to_string()],
    };
    assert!(matches!(
        repl.get_blob_range_with_record(&local_over_rec, 0, Some(4))
            .await,
        Err(StoreError::Corruption(_))
    ));
    assert!(
        !repl
            .inner
            .cache
            .lock()
            .unwrap()
            .contains_key(&local_over_id),
        "corrupt local blob must not populate cache"
    );

    // If cache was previously populated via unvalidated `get_blob`, `get_blob_range_with_record`
    // still detects the size mismatch on both range reads and EOF checks.
    assert!(repl.get_blob(&local_over_id).await.unwrap().is_some());
    assert!(
        repl.inner
            .cache
            .lock()
            .unwrap()
            .contains_key(&local_over_id)
    );
    assert!(matches!(
        repl.get_blob_range_with_record(&local_over_rec, 0, Some(2))
            .await,
        Err(StoreError::Corruption(_))
    ));
    assert!(matches!(
        repl.get_blob_range_with_record(&local_over_rec, 4, None)
            .await,
        Err(StoreError::Corruption(_))
    ));
}

#[tokio::test]
async fn corrupt_peer_falls_back_to_healthy_peer_and_returns_corruption_when_all_corrupt() {
    let local = Arc::new(ScriptedBlobStore::new("gs://local"));
    let peer1 = Arc::new(ScriptedBlobStore::new("gs://peer-1"));
    let peer2 = Arc::new(ScriptedBlobStore::new("gs://peer-2"));
    let metadata: Arc<dyn MetadataStore> = Arc::new(MemoryMetadataStore::new());
    metadata.register_project("proj", None).await.unwrap();

    let repl = ReplicatedBlobStore::new(
        local.clone(),
        vec![peer1.clone(), peer2.clone()],
        metadata.clone(),
        ReplicatedBlobStoreConfig {
            cache_capacity_bytes: 64 * 1024,
            replication_retry_budget: Duration::from_millis(200),
            initial_retry_backoff: Duration::from_millis(10),
            async_write_fanout: false,
            ..ReplicatedBlobStoreConfig::default()
        },
    );

    // Small blob: peer-1 is truncated, peer-2 is healthy -> served from peer-2, cached, repaired.
    let small_id = vec![0xe1; 20];
    let small_payload = Bytes::from_static(b"healthy small replica payload");
    peer1
        .put_blob(&small_id, Bytes::from_static(b"short"))
        .await
        .unwrap();
    peer2
        .put_blob(&small_id, small_payload.clone())
        .await
        .unwrap();
    let small_rec = BlobRecord {
        blob_id: small_id.clone(),
        content_size: small_payload.len() as u64,
        inline_content: None,
        primary_location: Some("gs://peer-1".to_string()),
        replicated_locations: vec!["gs://peer-1".to_string(), "gs://peer-2".to_string()],
    };
    metadata.put_blob_record("proj", &small_rec).await.unwrap();

    assert_eq!(
        repl.get_blob_range_with_record(&small_rec, 0, None)
            .await
            .unwrap(),
        Some(small_payload.clone())
    );
    let deadline = Instant::now() + Duration::from_secs(5);
    while repl.stats().read_repairs_completed.load(Ordering::Relaxed) < 1 {
        assert!(Instant::now() < deadline, "timed out waiting for repair");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(
        local.get_blob(&small_id).await.unwrap(),
        Some(small_payload)
    );

    // Large blob (> SMALL_BLOB_MAX_BYTES): peer-1 is oversized, peer-2 is healthy ->
    // tail read and EOF verification both fall back past peer-1 to peer-2.
    let large_id = vec![0xe2; 20];
    let large_len = SMALL_BLOB_MAX_BYTES as usize + 64;
    let large_payload = Bytes::from(vec![0x5a; large_len]);
    let mut oversized_payload = vec![0x5a; large_len + 1];
    oversized_payload[large_len] = 0xff;
    peer1
        .put_blob(&large_id, Bytes::from(oversized_payload))
        .await
        .unwrap();
    peer2
        .put_blob(&large_id, large_payload.clone())
        .await
        .unwrap();
    let large_rec = BlobRecord {
        blob_id: large_id.clone(),
        content_size: large_len as u64,
        inline_content: None,
        primary_location: Some("gs://peer-1".to_string()),
        replicated_locations: vec!["gs://peer-1".to_string(), "gs://peer-2".to_string()],
    };
    assert_eq!(
        repl.get_blob_range_with_record(&large_rec, large_len as u64 - 16, None)
            .await
            .unwrap(),
        Some(Bytes::from(vec![0x5a; 16]))
    );
    assert_eq!(
        repl.get_blob_range_with_record(&large_rec, large_len as u64, None)
            .await
            .unwrap(),
        Some(Bytes::new())
    );

    // All peers corrupt: returns Corruption with zero visibility-lag retries.
    let all_bad_id = vec![0xe3; 20];
    peer1
        .put_blob(&all_bad_id, Bytes::from_static(b"short"))
        .await
        .unwrap();
    peer2
        .put_blob(&all_bad_id, Bytes::from_static(b"also wrong size!!"))
        .await
        .unwrap();
    let all_bad_rec = BlobRecord {
        blob_id: all_bad_id.clone(),
        content_size: 10,
        inline_content: None,
        primary_location: Some("gs://peer-1".to_string()),
        replicated_locations: vec!["gs://peer-1".to_string(), "gs://peer-2".to_string()],
    };
    let retries_before = repl.stats().visibility_lag_retries.load(Ordering::Relaxed);
    assert!(matches!(
        repl.get_blob_range_with_record(&all_bad_rec, 0, None).await,
        Err(StoreError::Corruption(_))
    ));
    assert_eq!(
        repl.stats().visibility_lag_retries.load(Ordering::Relaxed),
        retries_before
    );
}

#[test]
fn drop_guards_recover_from_poisoned_mutexes() {
    let local: Arc<dyn BlobStore> = Arc::new(MemoryBlobStore::with_location("gs://local"));
    let metadata: Arc<dyn MetadataStore> = Arc::new(MemoryMetadataStore::new());
    let repl = ReplicatedBlobStore::new(
        local,
        vec![],
        metadata,
        ReplicatedBlobStoreConfig::default(),
    );
    let blob_id = vec![0xee; 20];
    let fanout_key = (blob_id.clone(), "gs://peer".to_string());

    let (tx, _rx) = watch::channel(None);
    repl.inner
        .inflight
        .lock()
        .unwrap()
        .insert(blob_id.clone(), tx.subscribe());
    repl.inner
        .repairs_in_flight
        .lock()
        .unwrap()
        .insert(blob_id.clone());
    repl.inner
        .fanouts_in_flight
        .lock()
        .unwrap()
        .insert(fanout_key.clone());

    // Poison all three tracking mutexes.
    let inner = repl.inner.clone();
    let _ = std::thread::spawn(move || {
        let _g1 = inner.inflight.lock().unwrap();
        let _g2 = inner.repairs_in_flight.lock().unwrap();
        let _g3 = inner.fanouts_in_flight.lock().unwrap();
        panic!("intentional poison");
    })
    .join();

    assert!(repl.inner.inflight.is_poisoned());
    assert!(repl.inner.repairs_in_flight.is_poisoned());
    assert!(repl.inner.fanouts_in_flight.is_poisoned());

    // Dropping the guards must recover without panicking and remove their entries.
    drop(InflightGuard {
        inner: repl.inner.clone(),
        blob_id: blob_id.clone(),
        tx: Some(tx),
    });
    drop(RepairGuard {
        inner: repl.inner.clone(),
        blob_id: blob_id.clone(),
    });
    drop(FanoutGuard {
        inner: repl.inner.clone(),
        key: fanout_key,
    });

    assert!(
        repl.inner
            .inflight
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .is_empty()
    );
    assert!(
        repl.inner
            .repairs_in_flight
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .is_empty()
    );
    assert!(
        repl.inner
            .fanouts_in_flight
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .is_empty()
    );
}

#[tokio::test]
async fn transient_local_unavailable_fallback_does_not_spawn_read_repair() {
    let local = Arc::new(ScriptedBlobStore::new("gs://local"));
    let peer = Arc::new(ScriptedBlobStore::new("gs://peer"));
    let metadata: Arc<dyn MetadataStore> = Arc::new(MemoryMetadataStore::new());
    metadata.register_project("proj", None).await.unwrap();

    let blob_id = vec![0xf1; 20];
    let payload = Bytes::from_static(b"served from peer during local outage");
    peer.put_blob(&blob_id, payload.clone()).await.unwrap();
    let record = BlobRecord {
        blob_id,
        content_size: payload.len() as u64,
        inline_content: None,
        primary_location: Some("gs://peer".to_string()),
        replicated_locations: vec!["gs://local".to_string(), "gs://peer".to_string()],
    };
    metadata.put_blob_record("proj", &record).await.unwrap();

    *local.fail_reads_after.lock().unwrap() =
        Some(StoreError::Unavailable("local 503 outage".into()));
    let repl = ReplicatedBlobStore::new(
        local.clone(),
        vec![peer],
        metadata,
        ReplicatedBlobStoreConfig::default(),
    );

    assert_eq!(
        repl.get_blob_range_with_record(&record, 0, None)
            .await
            .unwrap(),
        Some(payload)
    );
    assert_eq!(repl.stats().origin_fallbacks.load(Ordering::Relaxed), 1);
    tokio::time::sleep(Duration::from_millis(30)).await;
    assert_eq!(local.put_calls.load(Ordering::SeqCst), 0);
    assert_eq!(
        repl.stats().read_repairs_completed.load(Ordering::Relaxed),
        0
    );
}

#[tokio::test]
async fn corrupt_local_small_large_and_eof_fail_over_to_peer_without_repair_or_local_hits() {
    let local = Arc::new(ScriptedBlobStore::new("gs://local"));
    let peer = Arc::new(ScriptedBlobStore::new("gs://peer"));
    let metadata: Arc<dyn MetadataStore> = Arc::new(MemoryMetadataStore::new());
    metadata.register_project("proj", None).await.unwrap();

    let repl = ReplicatedBlobStore::new(
        local.clone(),
        vec![peer.clone()],
        metadata.clone(),
        ReplicatedBlobStoreConfig {
            cache_capacity_bytes: 64 * 1024,
            replication_retry_budget: Duration::from_millis(150),
            initial_retry_backoff: Duration::from_millis(10),
            async_write_fanout: false,
            ..ReplicatedBlobStoreConfig::default()
        },
    );

    // Small blob: local is truncated, peer is healthy -> fails over without incrementing
    // local_hits or spawning read-repair (which would mask corruption via 412).
    let small_id = vec![0xf2; 20];
    let small_payload = Bytes::from_static(b"healthy small blob from peer");
    local
        .put_blob(&small_id, Bytes::from_static(b"bad"))
        .await
        .unwrap();
    peer.put_blob(&small_id, small_payload.clone())
        .await
        .unwrap();
    let small_rec = BlobRecord {
        blob_id: small_id,
        content_size: small_payload.len() as u64,
        inline_content: None,
        primary_location: Some("gs://peer".to_string()),
        replicated_locations: vec!["gs://local".to_string(), "gs://peer".to_string()],
    };
    let local_puts_before = local.put_calls.load(Ordering::SeqCst);
    assert_eq!(
        repl.get_blob_range_with_record(&small_rec, 0, None)
            .await
            .unwrap(),
        Some(small_payload)
    );
    assert_eq!(repl.stats().local_hits.load(Ordering::Relaxed), 0);
    assert_eq!(repl.stats().local_corruption.load(Ordering::Relaxed), 1);
    assert_eq!(repl.stats().origin_fallbacks.load(Ordering::Relaxed), 1);
    tokio::time::sleep(Duration::from_millis(30)).await;
    assert_eq!(local.put_calls.load(Ordering::SeqCst), local_puts_before);
    assert_eq!(
        repl.stats().read_repairs_completed.load(Ordering::Relaxed),
        0
    );

    // Large blob (> SMALL_BLOB_MAX_BYTES): local is oversized (tail) and truncated (past
    // offset), peer is healthy -> range read and EOF check both fail over without inflating
    // local_hits.
    let large_id = vec![0xf3; 20];
    let large_len = SMALL_BLOB_MAX_BYTES as usize + 128;
    let large_payload = Bytes::from(vec![0x6b; large_len]);
    peer.put_blob(&large_id, large_payload).await.unwrap();
    let large_rec = BlobRecord {
        blob_id: large_id.clone(),
        content_size: large_len as u64,
        inline_content: None,
        primary_location: Some("gs://peer".to_string()),
        replicated_locations: vec!["gs://local".to_string(), "gs://peer".to_string()],
    };

    // Oversized local object.
    local
        .put_blob(&large_id, Bytes::from(vec![0x6b; large_len + 1]))
        .await
        .unwrap();
    assert_eq!(
        repl.get_blob_range_with_record(&large_rec, large_len as u64 - 32, None)
            .await
            .unwrap(),
        Some(Bytes::from(vec![0x6b; 32]))
    );
    assert_eq!(
        repl.get_blob_range_with_record(&large_rec, large_len as u64, None)
            .await
            .unwrap(),
        Some(Bytes::new())
    );
    assert_eq!(repl.stats().local_hits.load(Ordering::Relaxed), 0);

    // Local object truncated before the requested offset (local OutOfRange).
    let trunc_id = vec![0xf4; 20];
    let trunc_payload = Bytes::from(vec![0x7c; large_len]);
    local
        .put_blob(&trunc_id, Bytes::from(vec![0x7c; 64]))
        .await
        .unwrap();
    peer.put_blob(&trunc_id, trunc_payload).await.unwrap();
    let trunc_rec = BlobRecord {
        blob_id: trunc_id,
        content_size: large_len as u64,
        inline_content: None,
        primary_location: Some("gs://peer".to_string()),
        replicated_locations: vec!["gs://local".to_string(), "gs://peer".to_string()],
    };
    assert_eq!(
        repl.get_blob_range_with_record(&trunc_rec, large_len as u64 - 32, None)
            .await
            .unwrap(),
        Some(Bytes::from(vec![0x7c; 32]))
    );
    assert_eq!(
        repl.get_blob_range_with_record(&trunc_rec, large_len as u64, None)
            .await
            .unwrap(),
        Some(Bytes::new())
    );
    assert_eq!(repl.stats().local_hits.load(Ordering::Relaxed), 0);

    // No healthy peer (single local store with retry budget): returns Corruption immediately
    // with zero retries, zero local_hits, and zero cache insertions.
    let solo_local = Arc::new(ScriptedBlobStore::new("gs://solo-local"));
    let solo_repl = ReplicatedBlobStore::new(
        solo_local.clone(),
        vec![],
        metadata,
        ReplicatedBlobStoreConfig {
            cache_capacity_bytes: 64 * 1024,
            replication_retry_budget: Duration::from_millis(150),
            initial_retry_backoff: Duration::from_millis(10),
            async_write_fanout: false,
            ..ReplicatedBlobStoreConfig::default()
        },
    );
    let solo_bad_id = vec![0xf5; 20];
    solo_local
        .put_blob(&solo_bad_id, Bytes::from(vec![0x11; large_len + 1]))
        .await
        .unwrap();
    let solo_bad_rec = BlobRecord {
        blob_id: solo_bad_id.clone(),
        content_size: large_len as u64,
        inline_content: None,
        primary_location: Some("gs://solo-local".to_string()),
        replicated_locations: vec!["gs://solo-local".to_string()],
    };
    assert!(matches!(
        solo_repl
            .get_blob_range_with_record(&solo_bad_rec, large_len as u64 - 16, None)
            .await,
        Err(StoreError::Corruption(_))
    ));
    assert!(matches!(
        solo_repl
            .get_blob_range_with_record(&solo_bad_rec, large_len as u64, None)
            .await,
        Err(StoreError::Corruption(_))
    ));
    assert_eq!(solo_repl.stats().local_hits.load(Ordering::Relaxed), 0);
    assert_eq!(
        solo_repl
            .stats()
            .visibility_lag_retries
            .load(Ordering::Relaxed),
        0
    );
    assert!(
        !solo_repl
            .inner
            .cache
            .lock()
            .unwrap()
            .contains_key(&solo_bad_id)
    );
}

#[tokio::test]
async fn has_blob_handles_inline_without_peers_and_visibility_lag_retries() {
    let local = Arc::new(ScriptedBlobStore::new("gs://local"));
    let metadata: Arc<dyn MetadataStore> = Arc::new(MemoryMetadataStore::new());
    metadata.register_project("proj", None).await.unwrap();

    let inline_id = vec![0xf6; 20];
    let inline_payload = Bytes::from_static(b"inline with zero peers");
    metadata
        .put_blob_record(
            "proj",
            &BlobRecord {
                blob_id: inline_id.clone(),
                content_size: inline_payload.len() as u64,
                inline_content: Some(inline_payload.clone()),
                primary_location: None,
                replicated_locations: vec![],
            },
        )
        .await
        .unwrap();

    let corrupt_inline_id = vec![0xf7; 20];
    let corrupt_inline_rec = BlobRecord {
        blob_id: corrupt_inline_id.clone(),
        content_size: 99,
        inline_content: Some(Bytes::from_static(b"short")),
        primary_location: None,
        replicated_locations: vec![],
    };
    metadata
        .put_blob_record("proj", &corrupt_inline_rec)
        .await
        .unwrap();

    let lagging_id = vec![0xf8; 20];
    let lagging_payload = Bytes::from_static(b"visible after retry");
    let lagging_len = lagging_payload.len() as u64;
    local.put_blob(&lagging_id, lagging_payload).await.unwrap();
    metadata
        .put_blob_record(
            "proj",
            &BlobRecord {
                blob_id: lagging_id.clone(),
                content_size: lagging_len,
                inline_content: None,
                primary_location: Some("gs://local".to_string()),
                replicated_locations: vec!["gs://local".to_string()],
            },
        )
        .await
        .unwrap();

    let repl = ReplicatedBlobStore::new(
        local.clone(),
        vec![],
        metadata,
        ReplicatedBlobStoreConfig {
            cache_capacity_bytes: 0,
            replication_retry_budget: Duration::from_millis(500),
            initial_retry_backoff: Duration::from_millis(10),
            async_write_fanout: false,
            ..ReplicatedBlobStoreConfig::default()
        },
    );

    // Inline blob returns true even when no peers are configured.
    assert!(repl.has_blob(&inline_id).await.unwrap());
    assert_eq!(
        repl.get_blob(&inline_id).await.unwrap(),
        Some(inline_payload)
    );

    // Corrupt inline blob is rejected by both `has_blob` and `verify_eof_with_record`.
    assert!(matches!(
        repl.has_blob(&corrupt_inline_id).await,
        Err(StoreError::Corruption(_))
    ));
    assert!(matches!(
        repl.verify_eof_with_record(&corrupt_inline_rec).await,
        Err(StoreError::Corruption(_))
    ));

    // Metadata-confirmed lagging blob succeeds via VisibilityRetry.
    local.miss_first_n_reads.store(1, Ordering::SeqCst);
    assert!(repl.has_blob(&lagging_id).await.unwrap());
    assert_eq!(
        repl.stats().visibility_lag_retries.load(Ordering::Relaxed),
        1
    );

    // Unconfirmed missing blob fast-fails with zero retries.
    let retries_before = repl.stats().visibility_lag_retries.load(Ordering::Relaxed);
    assert!(!repl.has_blob(&[0xf9; 20]).await.unwrap());
    assert_eq!(
        repl.stats().visibility_lag_retries.load(Ordering::Relaxed),
        retries_before
    );
}

#[tokio::test]
async fn spawn_read_repair_deduplicates_before_checking_semaphore_saturation() {
    let local: Arc<dyn BlobStore> = Arc::new(MemoryBlobStore::with_location("gs://local"));
    let metadata: Arc<dyn MetadataStore> = Arc::new(MemoryMetadataStore::new());
    let repl = ReplicatedBlobStore::new(
        local,
        vec![],
        metadata,
        ReplicatedBlobStoreConfig::default(),
    );

    let blob_id = vec![0xfa; 20];
    repl.inner
        .repairs_in_flight
        .lock()
        .unwrap()
        .insert(blob_id.clone());
    let held_permits = repl
        .inner
        .bg_tasks
        .clone()
        .acquire_many_owned(DEFAULT_MAX_BACKGROUND_TASKS as u32)
        .await
        .unwrap();

    repl.inner
        .spawn_read_repair(blob_id.clone(), Bytes::from_static(b"duplicate repair"));

    assert_eq!(
        repl.stats()
            .read_repairs_deduplicated
            .load(Ordering::Relaxed),
        1
    );
    assert!(
        repl.inner
            .repairs_in_flight
            .lock()
            .unwrap()
            .contains(&blob_id)
    );
    drop(held_permits);
}

#[tokio::test]
async fn partial_read_of_uncacheable_small_blob_uses_ranged_read_not_full_fetch() {
    let local = Arc::new(ScriptedBlobStore::new("gs://local"));
    let metadata: Arc<dyn MetadataStore> = Arc::new(MemoryMetadataStore::new());
    let blob_id = vec![0xfb; 20];
    let payload = Bytes::from(vec![0x42; 64 * 1024]);
    let payload_len = payload.len();
    local.put_blob(&blob_id, payload).await.unwrap();
    let record = BlobRecord {
        blob_id,
        content_size: payload_len as u64,
        inline_content: None,
        primary_location: Some("gs://local".to_string()),
        replicated_locations: vec!["gs://local".to_string()],
    };

    for capacity in [0usize, 1024] {
        local.full_read_calls.store(0, Ordering::SeqCst);
        local.range_read_calls.store(0, Ordering::SeqCst);
        local.record_read_calls.store(0, Ordering::SeqCst);
        let repl = ReplicatedBlobStore::new(
            local.clone(),
            vec![],
            metadata.clone(),
            ReplicatedBlobStoreConfig {
                cache_capacity_bytes: capacity,
                ..ReplicatedBlobStoreConfig::default()
            },
        );

        let slice = repl
            .get_blob_range_with_record(&record, 128, Some(32))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(slice.len(), 32);
        assert_eq!(
            local.full_read_calls.load(Ordering::SeqCst),
            0,
            "partial read with cache_capacity_bytes={capacity} must not fetch full blob"
        );
        assert_eq!(local.range_read_calls.load(Ordering::SeqCst), 1);
        assert_eq!(local.record_read_calls.load(Ordering::SeqCst), 1);

        // Full reads still use singleflight and propagate `known_record` via
        // `get_blob_range_with_record(record, 0, None)`.
        let full = repl
            .get_blob_range_with_record(&record, 0, None)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(full.len(), payload_len);
        assert_eq!(local.full_read_calls.load(Ordering::SeqCst), 1);
        assert_eq!(local.range_read_calls.load(Ordering::SeqCst), 1);
        assert_eq!(local.record_read_calls.load(Ordering::SeqCst), 2);
    }
}

#[tokio::test]
async fn full_read_propagates_record_on_known_record_and_peer_fallback() {
    let local = Arc::new(ScriptedBlobStore::new("gs://local"));
    let peer = Arc::new(ScriptedBlobStore::new("gs://peer"));
    let metadata: Arc<dyn MetadataStore> = Arc::new(MemoryMetadataStore::new());
    metadata.register_project("proj", None).await.unwrap();

    let blob_id = vec![0xfc; 20];
    let payload = Bytes::from_static(b"peer-only full blob payload");
    peer.put_blob(&blob_id, payload.clone()).await.unwrap();
    let record = BlobRecord {
        blob_id: blob_id.clone(),
        content_size: payload.len() as u64,
        inline_content: None,
        primary_location: Some("gs://peer".to_string()),
        replicated_locations: vec!["gs://peer".to_string()],
    };
    metadata.put_blob_record("proj", &record).await.unwrap();

    let repl = ReplicatedBlobStore::new(
        local.clone(),
        vec![peer.clone()],
        metadata,
        ReplicatedBlobStoreConfig {
            cache_capacity_bytes: 0,
            ..ReplicatedBlobStoreConfig::default()
        },
    );

    // Unrecorded `get_blob` queries local without a record, then propagates the fetched
    // metadata record on peer fallback.
    assert_eq!(
        repl.get_blob(&blob_id).await.unwrap(),
        Some(payload.clone())
    );
    assert_eq!(local.full_read_calls.load(Ordering::SeqCst), 1);
    assert_eq!(local.record_read_calls.load(Ordering::SeqCst), 0);
    assert_eq!(peer.full_read_calls.load(Ordering::SeqCst), 1);
    assert_eq!(peer.record_read_calls.load(Ordering::SeqCst), 1);
    assert_eq!(peer.range_read_calls.load(Ordering::SeqCst), 0);

    // Record-aware full read propagates `record` to local immediately too.
    local.full_read_calls.store(0, Ordering::SeqCst);
    local.record_read_calls.store(0, Ordering::SeqCst);
    local.put_blob(&blob_id, payload.clone()).await.unwrap();
    assert_eq!(
        repl.get_blob_range_with_record(&record, 0, None)
            .await
            .unwrap(),
        Some(payload)
    );
    assert_eq!(local.full_read_calls.load(Ordering::SeqCst), 1);
    assert_eq!(local.record_read_calls.load(Ordering::SeqCst), 1);
    assert_eq!(local.range_read_calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn default_config_disables_cross_request_blob_cache() {
    let default_cfg = ReplicatedBlobStoreConfig::default();
    assert_eq!(default_cfg.cache_capacity_bytes, 0);

    let local = Arc::new(ScriptedBlobStore::new("gs://local"));
    let metadata: Arc<dyn MetadataStore> = Arc::new(MemoryMetadataStore::new());
    let blob_id = vec![0xfd; 20];
    let payload = Bytes::from_static(b"uncached by default");
    local.put_blob(&blob_id, payload.clone()).await.unwrap();

    let repl = ReplicatedBlobStore::new(local.clone(), vec![], metadata, default_cfg);
    assert_eq!(
        repl.get_blob(&blob_id).await.unwrap(),
        Some(payload.clone())
    );
    assert_eq!(repl.get_blob(&blob_id).await.unwrap(), Some(payload));
    assert_eq!(repl.stats().cache_hits.load(Ordering::Relaxed), 0);
    assert_eq!(repl.stats().local_hits.load(Ordering::Relaxed), 2);
    assert_eq!(local.full_read_calls.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn resource_exhausted_never_retries_or_remaps_even_with_retry_budget() {
    let local = Arc::new(ScriptedBlobStore::new("gs://local"));
    let peer = Arc::new(ScriptedBlobStore::new("gs://peer"));
    let metadata: Arc<dyn MetadataStore> = Arc::new(MemoryMetadataStore::new());
    metadata.register_project("proj", None).await.unwrap();

    let small_id = vec![0x9a; 20];
    let small_payload = Bytes::from_static(b"small blob payload");
    let small_rec = BlobRecord {
        blob_id: small_id.clone(),
        content_size: small_payload.len() as u64,
        inline_content: None,
        primary_location: Some("gs://peer".to_string()),
        replicated_locations: vec!["gs://local".to_string(), "gs://peer".to_string()],
    };
    metadata.put_blob_record("proj", &small_rec).await.unwrap();

    let large_id = vec![0x9b; 20];
    let large_len = SMALL_BLOB_MAX_BYTES + 64;
    let large_rec = BlobRecord {
        blob_id: large_id.clone(),
        content_size: large_len,
        inline_content: None,
        primary_location: Some("gs://peer".to_string()),
        replicated_locations: vec!["gs://local".to_string(), "gs://peer".to_string()],
    };
    metadata.put_blob_record("proj", &large_rec).await.unwrap();

    // Seed peer with healthy small blob so we prove local ResourceExhausted fails immediately
    // without falling back to peers or entering the visibility retry loop.
    peer.put_blob(&small_id, small_payload).await.unwrap();

    let repl = Arc::new(ReplicatedBlobStore::new(
        local.clone(),
        vec![peer.clone()],
        metadata,
        ReplicatedBlobStoreConfig {
            cache_capacity_bytes: 0,
            replication_retry_budget: Duration::from_millis(500),
            initial_retry_backoff: Duration::from_millis(10),
            async_write_fanout: false,
            ..ReplicatedBlobStoreConfig::default()
        },
    ));

    let assert_resource_exhausted = |err: StoreError, ctx: &str| {
        assert!(
            matches!(err, StoreError::ResourceExhausted(_)),
            "{ctx}: expected StoreError::ResourceExhausted, got {err:?}"
        );
        let status = tonic::Status::from(err);
        assert_eq!(
            status.code(),
            tonic::Code::ResourceExhausted,
            "{ctx}: must map to RESOURCE_EXHAUSTED, never DEADLINE_EXCEEDED"
        );
    };

    // Case 1: local returns ResourceExhausted -> 1 local attempt, 0 peer attempts, 0 retries.
    *local.fail_reads_after.lock().unwrap() =
        Some(StoreError::ResourceExhausted("local 429 quota".into()));
    *peer.fail_reads_after.lock().unwrap() = None;

    for (label, fut_err) in [
        (
            "local get_blob",
            repl.get_blob(&small_id).await.unwrap_err(),
        ),
        (
            "local get_blob_range",
            repl.get_blob_range(&small_id, 0, Some(5))
                .await
                .unwrap_err(),
        ),
        (
            "local get_blob_range_with_record small",
            repl.get_blob_range_with_record(&small_rec, 0, None)
                .await
                .unwrap_err(),
        ),
        (
            "local get_blob_range_with_record large range",
            repl.get_blob_range_with_record(&large_rec, 64, Some(32))
                .await
                .unwrap_err(),
        ),
        (
            "local get_blob_range_with_record eof",
            repl.get_blob_range_with_record(&small_rec, small_rec.content_size, None)
                .await
                .unwrap_err(),
        ),
        (
            "local get_blob_range_stream large",
            repl.clone()
                .get_blob_range_stream(large_rec.clone(), 0, Some(64))
                .await
                .unwrap_err(),
        ),
        (
            "local has_blob",
            repl.has_blob(&small_id).await.unwrap_err(),
        ),
    ] {
        assert_resource_exhausted(fut_err, label);
    }
    assert_eq!(
        local.total_read_attempts(),
        7,
        "each of the 7 local ResourceExhausted calls must execute exactly 1 attempt"
    );
    assert_eq!(
        peer.total_read_attempts(),
        0,
        "local ResourceExhausted must not fail over to peers"
    );
    assert_eq!(
        repl.stats().visibility_lag_retries.load(Ordering::Relaxed),
        0
    );

    // Case 2: local cleanly misses (404), peer returns ResourceExhausted -> 1 attempt each, 0 retries.
    *local.fail_reads_after.lock().unwrap() = None;
    *peer.fail_reads_after.lock().unwrap() =
        Some(StoreError::ResourceExhausted("peer 429 quota".into()));
    local.reset_read_counts();
    peer.reset_read_counts();

    for (label, fut_err) in [
        ("peer get_blob", repl.get_blob(&small_id).await.unwrap_err()),
        (
            "peer get_blob_range_with_record large range",
            repl.get_blob_range_with_record(&large_rec, 64, Some(32))
                .await
                .unwrap_err(),
        ),
        (
            "peer get_blob_range_with_record eof",
            repl.get_blob_range_with_record(&small_rec, small_rec.content_size, None)
                .await
                .unwrap_err(),
        ),
        (
            "peer get_blob_range_stream large",
            repl.clone()
                .get_blob_range_stream(large_rec.clone(), 0, Some(64))
                .await
                .unwrap_err(),
        ),
        ("peer has_blob", repl.has_blob(&small_id).await.unwrap_err()),
    ] {
        assert_resource_exhausted(fut_err, label);
    }
    assert_eq!(
        local.total_read_attempts(),
        5,
        "each peer-ResourceExhausted call must query local exactly once"
    );
    assert_eq!(
        peer.total_read_attempts(),
        5,
        "each peer-ResourceExhausted call must query peer exactly once without retrying"
    );
    assert_eq!(
        repl.stats().visibility_lag_retries.load(Ordering::Relaxed),
        0
    );

    // Case 3: local returns Unavailable, peer returns ResourceExhausted -> must not retry and
    // must preserve ResourceExhausted rather than masking it with Unavailable or DeadlineExceeded.
    *local.fail_reads_after.lock().unwrap() =
        Some(StoreError::Unavailable("local 503 outage".into()));
    *peer.fail_reads_after.lock().unwrap() =
        Some(StoreError::ResourceExhausted("peer 429 quota".into()));
    local.reset_read_counts();
    peer.reset_read_counts();

    for (label, fut_err) in [
        (
            "mixed get_blob",
            repl.get_blob(&small_id).await.unwrap_err(),
        ),
        (
            "mixed get_blob_range_with_record large range",
            repl.get_blob_range_with_record(&large_rec, 64, Some(32))
                .await
                .unwrap_err(),
        ),
        (
            "mixed get_blob_range_with_record eof",
            repl.get_blob_range_with_record(&small_rec, small_rec.content_size, None)
                .await
                .unwrap_err(),
        ),
        (
            "mixed get_blob_range_stream large",
            repl.clone()
                .get_blob_range_stream(large_rec, 0, Some(64))
                .await
                .unwrap_err(),
        ),
        (
            "mixed has_blob",
            repl.has_blob(&small_id).await.unwrap_err(),
        ),
    ] {
        assert_resource_exhausted(fut_err, label);
    }
    assert_eq!(local.total_read_attempts(), 5);
    assert_eq!(peer.total_read_attempts(), 5);
    assert_eq!(
        repl.stats().visibility_lag_retries.load(Ordering::Relaxed),
        0
    );
}

#[tokio::test]
async fn peer_resource_exhausted_fails_fast_without_querying_subsequent_peers() {
    let local = Arc::new(ScriptedBlobStore::new("gs://local"));
    let peer1 = Arc::new(ScriptedBlobStore::new("gs://peer-1"));
    let peer2 = Arc::new(ScriptedBlobStore::new("gs://peer-2"));
    let metadata: Arc<dyn MetadataStore> = Arc::new(MemoryMetadataStore::new());
    metadata.register_project("proj", None).await.unwrap();

    let small_id = vec![0x9c; 20];
    let small_payload = Bytes::from_static(b"small blob held on peer 2");
    let small_rec = BlobRecord {
        blob_id: small_id.clone(),
        content_size: small_payload.len() as u64,
        inline_content: None,
        primary_location: Some("gs://peer-1".to_string()),
        replicated_locations: vec![
            "gs://local".to_string(),
            "gs://peer-1".to_string(),
            "gs://peer-2".to_string(),
        ],
    };
    metadata.put_blob_record("proj", &small_rec).await.unwrap();

    let large_id = vec![0x9d; 20];
    let large_len = SMALL_BLOB_MAX_BYTES as usize + 64;
    let large_payload = Bytes::from(vec![0x5a; large_len]);
    let large_rec = BlobRecord {
        blob_id: large_id.clone(),
        content_size: large_len as u64,
        inline_content: None,
        primary_location: Some("gs://peer-1".to_string()),
        replicated_locations: vec![
            "gs://local".to_string(),
            "gs://peer-1".to_string(),
            "gs://peer-2".to_string(),
        ],
    };
    metadata.put_blob_record("proj", &large_rec).await.unwrap();

    // Seed peer 2 with healthy small and large blobs so any unintended failover would succeed.
    peer2
        .put_blob(&small_id, small_payload.clone())
        .await
        .unwrap();
    peer2
        .put_blob(&large_id, large_payload.clone())
        .await
        .unwrap();

    let repl = Arc::new(ReplicatedBlobStore::new(
        local.clone(),
        vec![peer1.clone(), peer2.clone()],
        metadata,
        ReplicatedBlobStoreConfig {
            cache_capacity_bytes: 0,
            replication_retry_budget: Duration::from_millis(500),
            initial_retry_backoff: Duration::from_millis(10),
            async_write_fanout: false,
            ..ReplicatedBlobStoreConfig::default()
        },
    ));

    let assert_resource_exhausted = |err: StoreError, ctx: &str| {
        assert!(
            matches!(err, StoreError::ResourceExhausted(_)),
            "{ctx}: expected StoreError::ResourceExhausted, got {err:?}"
        );
        let status = tonic::Status::from(err);
        assert_eq!(
            status.code(),
            tonic::Code::ResourceExhausted,
            "{ctx}: must map to RESOURCE_EXHAUSTED"
        );
    };

    // Case 1: local cleanly misses (404), peer 1 returns ResourceExhausted -> fail fast without
    // touching peer 2 across get_blob, get_blob_range, large range, EOF check, stream, and has_blob.
    *peer1.fail_reads_after.lock().unwrap() =
        Some(StoreError::ResourceExhausted("peer-1 429 quota".into()));

    for (label, err) in [
        ("get_blob", repl.get_blob(&small_id).await.unwrap_err()),
        (
            "get_blob_range small",
            repl.get_blob_range(&small_id, 0, Some(5))
                .await
                .unwrap_err(),
        ),
        (
            "get_blob_range_with_record large range",
            repl.get_blob_range_with_record(&large_rec, 64, Some(32))
                .await
                .unwrap_err(),
        ),
        (
            "get_blob_range_with_record eof",
            repl.get_blob_range_with_record(&small_rec, small_rec.content_size, None)
                .await
                .unwrap_err(),
        ),
        (
            "get_blob_range_stream large",
            repl.clone()
                .get_blob_range_stream(large_rec.clone(), 0, Some(64))
                .await
                .unwrap_err(),
        ),
        ("has_blob", repl.has_blob(&small_id).await.unwrap_err()),
    ] {
        assert_resource_exhausted(err, label);
    }

    assert_eq!(local.total_read_attempts(), 6);
    assert_eq!(peer1.total_read_attempts(), 6);
    assert_eq!(
        peer2.total_read_attempts(),
        0,
        "peer 1 ResourceExhausted must not fail over to peer 2"
    );
    assert_eq!(peer2.record_read_calls.load(Ordering::SeqCst), 0);
    assert_eq!(
        repl.stats().visibility_lag_retries.load(Ordering::Relaxed),
        0
    );
    assert_eq!(repl.stats().origin_fallbacks.load(Ordering::Relaxed), 0);

    // Case 2: local returns Unavailable and peer 1 returns ResourceExhausted -> still fail fast
    // with ResourceExhausted and 0 calls to peer 2.
    *local.fail_reads_after.lock().unwrap() =
        Some(StoreError::Unavailable("local 503 outage".into()));
    local.reset_read_counts();
    peer1.reset_read_counts();
    peer2.reset_read_counts();

    for (label, err) in [
        (
            "mixed get_blob",
            repl.get_blob(&small_id).await.unwrap_err(),
        ),
        (
            "mixed get_blob_range small",
            repl.get_blob_range(&small_id, 0, Some(5))
                .await
                .unwrap_err(),
        ),
        (
            "mixed get_blob_range_with_record eof",
            repl.get_blob_range_with_record(&small_rec, small_rec.content_size, None)
                .await
                .unwrap_err(),
        ),
        (
            "mixed get_blob_range_stream large",
            repl.clone()
                .get_blob_range_stream(large_rec.clone(), 0, Some(64))
                .await
                .unwrap_err(),
        ),
        (
            "mixed has_blob",
            repl.has_blob(&small_id).await.unwrap_err(),
        ),
    ] {
        assert_resource_exhausted(err, label);
    }

    assert_eq!(local.total_read_attempts(), 5);
    assert_eq!(peer1.total_read_attempts(), 5);
    assert_eq!(
        peer2.total_read_attempts(),
        0,
        "mixed local Unavailable + peer 1 ResourceExhausted must not fail over to peer 2"
    );
    assert_eq!(peer2.record_read_calls.load(Ordering::SeqCst), 0);
    assert_eq!(
        repl.stats().visibility_lag_retries.load(Ordering::Relaxed),
        0
    );

    // Positive control: when peer 1 returns Unavailable instead of ResourceExhausted (while local
    // stays Unavailable so background read-repair does not race with later checks), failover to
    // peer 2 succeeds on all read paths, proving peer 2 is wired and reachable.
    *peer1.fail_reads_after.lock().unwrap() =
        Some(StoreError::Unavailable("peer-1 503 outage".into()));
    peer2.reset_read_counts();

    assert_eq!(
        repl.get_blob(&small_id).await.unwrap(),
        Some(small_payload.clone())
    );
    assert_eq!(
        repl.get_blob_range(&small_id, 0, Some(5)).await.unwrap(),
        Some(small_payload.slice(..5))
    );
    assert_eq!(
        repl.get_blob_range_with_record(&small_rec, small_rec.content_size, None)
            .await
            .unwrap(),
        Some(Bytes::new())
    );
    let mut rx = repl
        .clone()
        .get_blob_range_stream(large_rec, 0, Some(64))
        .await
        .unwrap()
        .expect("stream from peer 2");
    let mut streamed = Vec::new();
    while let Some(chunk) = rx.recv().await {
        streamed.extend_from_slice(&chunk.unwrap());
    }
    assert_eq!(streamed.as_slice(), &large_payload[..64]);
    assert!(repl.has_blob(&small_id).await.unwrap());
    assert_eq!(peer2.total_read_attempts(), 5);
}

#[tokio::test]
async fn integrity_verifier_rejects_corrupt_peer_bytes_and_fails_over_to_healthy_peer() {
    let local = Arc::new(ScriptedBlobStore::new("gs://local"));
    let peer1 = Arc::new(ScriptedBlobStore::new("gs://peer-1"));
    let peer2 = Arc::new(ScriptedBlobStore::new("gs://peer-2"));
    let metadata: Arc<dyn MetadataStore> = Arc::new(MemoryMetadataStore::new());
    metadata.register_project("proj", None).await.unwrap();

    let repl = ReplicatedBlobStore::new(
        local.clone(),
        vec![peer1.clone(), peer2.clone()],
        metadata.clone(),
        ReplicatedBlobStoreConfig {
            cache_capacity_bytes: 64 * 1024,
            replication_retry_budget: Duration::from_millis(200),
            initial_retry_backoff: Duration::from_millis(10),
            async_write_fanout: false,
            integrity_verifier: Some(Arc::new(verify_git_blob_sha1)),
            ..ReplicatedBlobStoreConfig::default()
        },
    );

    // Case 1: peer-1 holds corrupt bytes matching `content_size` (exact same length) while
    // peer-2 holds the authentic bytes. Peer-1 must be rejected without caching or repairing
    // corrupt bytes, and failover to peer-2 must serve, cache, and read-repair the valid bytes.
    let healthy_payload = Bytes::from_static(b"authentic git blob bytes for sha1");
    let corrupt_same_len = Bytes::from_static(b"CORRUPTED git blob bytes for sha1");
    assert_eq!(healthy_payload.len(), corrupt_same_len.len());
    let blob_id = crate::hash_utils::try_compute_git_blob_hash(&healthy_payload).unwrap();

    peer1
        .put_blob(&blob_id, corrupt_same_len.clone())
        .await
        .unwrap();
    peer2
        .put_blob(&blob_id, healthy_payload.clone())
        .await
        .unwrap();
    let record = BlobRecord {
        blob_id: blob_id.clone(),
        content_size: healthy_payload.len() as u64,
        inline_content: None,
        primary_location: Some("gs://peer-1".to_string()),
        replicated_locations: vec!["gs://peer-1".to_string(), "gs://peer-2".to_string()],
    };
    metadata.put_blob_record("proj", &record).await.unwrap();

    assert_eq!(
        repl.get_blob_range_with_record(&record, 0, None)
            .await
            .unwrap(),
        Some(healthy_payload.clone())
    );
    assert_eq!(repl.stats().local_corruption.load(Ordering::Relaxed), 0);
    assert_eq!(repl.stats().origin_fallbacks.load(Ordering::Relaxed), 1);

    let deadline = Instant::now() + Duration::from_secs(5);
    while repl.stats().read_repairs_completed.load(Ordering::Relaxed) < 1 {
        assert!(Instant::now() < deadline, "timed out waiting for repair");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(
        local.get_blob(&blob_id).await.unwrap(),
        Some(healthy_payload.clone()),
        "read-repair must persist only integrity-verified bytes"
    );
    assert_eq!(
        repl.inner.cache.lock().unwrap().get(&blob_id),
        Some(healthy_payload)
    );

    // Case 2: all peers return same-length bytes that fail SHA-1 verification -> returns
    // StoreError::Corruption with zero visibility retries, zero cache insertions, and zero
    // local read-repair writes.
    let all_bad_healthy = Bytes::from_static(b"all peers corrupted blob");
    let all_bad_id = crate::hash_utils::try_compute_git_blob_hash(&all_bad_healthy).unwrap();
    let bad_a = Bytes::from_static(b"ALL PEERS CORRUPTED BLOB");
    let bad_b = Bytes::from_static(b"zzzzzzzzzzzzzzzzzzzzzzzz");
    assert_eq!(bad_a.len(), all_bad_healthy.len());
    assert_eq!(bad_b.len(), all_bad_healthy.len());

    peer1.put_blob(&all_bad_id, bad_a).await.unwrap();
    peer2.put_blob(&all_bad_id, bad_b).await.unwrap();
    let all_bad_rec = BlobRecord {
        blob_id: all_bad_id.clone(),
        content_size: all_bad_healthy.len() as u64,
        inline_content: None,
        primary_location: Some("gs://peer-1".to_string()),
        replicated_locations: vec!["gs://peer-1".to_string(), "gs://peer-2".to_string()],
    };
    metadata
        .put_blob_record("proj", &all_bad_rec)
        .await
        .unwrap();

    let local_puts_before = local.put_calls.load(Ordering::SeqCst);
    let retries_before = repl.stats().visibility_lag_retries.load(Ordering::Relaxed);
    let fallbacks_before = repl.stats().origin_fallbacks.load(Ordering::Relaxed);

    assert!(matches!(
        repl.get_blob_range_with_record(&all_bad_rec, 0, None).await,
        Err(StoreError::Corruption(_))
    ));
    assert!(matches!(
        repl.get_blob(&all_bad_id).await,
        Err(StoreError::Corruption(_))
    ));
    tokio::time::sleep(Duration::from_millis(30)).await;

    assert!(
        !repl.inner.cache.lock().unwrap().contains_key(&all_bad_id),
        "corrupt peer blob must never populate cache"
    );
    assert_eq!(
        local.put_calls.load(Ordering::SeqCst),
        local_puts_before,
        "corrupt peer blob must never trigger local read-repair"
    );
    assert_eq!(
        repl.stats().visibility_lag_retries.load(Ordering::Relaxed),
        retries_before,
        "peer integrity corruption must skip visibility-lag retries"
    );
    assert_eq!(
        repl.stats().origin_fallbacks.load(Ordering::Relaxed),
        fallbacks_before
    );
    assert_eq!(repl.stats().local_corruption.load(Ordering::Relaxed), 0);
}

#[tokio::test]
async fn integrity_verifier_tracks_local_corruption_and_fails_over_without_read_repair() {
    let local = Arc::new(ScriptedBlobStore::new("gs://local"));
    let peer = Arc::new(ScriptedBlobStore::new("gs://peer"));
    let metadata: Arc<dyn MetadataStore> = Arc::new(MemoryMetadataStore::new());
    metadata.register_project("proj", None).await.unwrap();

    let healthy_payload = Bytes::from_static(b"authentic local failover payload");
    let corrupt_same_len = Bytes::from_static(b"CORRUPTED local failover payload");
    assert_eq!(healthy_payload.len(), corrupt_same_len.len());
    let blob_id = crate::hash_utils::try_compute_git_blob_hash(&healthy_payload).unwrap();

    local
        .put_blob(&blob_id, corrupt_same_len.clone())
        .await
        .unwrap();
    peer.put_blob(&blob_id, healthy_payload.clone())
        .await
        .unwrap();
    let record = BlobRecord {
        blob_id: blob_id.clone(),
        content_size: healthy_payload.len() as u64,
        inline_content: None,
        primary_location: Some("gs://peer".to_string()),
        replicated_locations: vec!["gs://local".to_string(), "gs://peer".to_string()],
    };
    metadata.put_blob_record("proj", &record).await.unwrap();

    let repl = ReplicatedBlobStore::new(
        local.clone(),
        vec![peer.clone()],
        metadata.clone(),
        ReplicatedBlobStoreConfig {
            cache_capacity_bytes: 0,
            integrity_verifier: Some(Arc::new(verify_git_blob_sha1)),
            ..ReplicatedBlobStoreConfig::default()
        },
    );

    let local_puts_before = local.put_calls.load(Ordering::SeqCst);
    assert_eq!(
        repl.get_blob_range_with_record(&record, 0, None)
            .await
            .unwrap(),
        Some(healthy_payload.clone())
    );
    assert_eq!(
        repl.get_blob(&blob_id).await.unwrap(),
        Some(healthy_payload)
    );
    assert_eq!(repl.stats().local_hits.load(Ordering::Relaxed), 0);
    assert_eq!(repl.stats().local_corruption.load(Ordering::Relaxed), 2);
    assert_eq!(repl.stats().origin_fallbacks.load(Ordering::Relaxed), 2);

    tokio::time::sleep(Duration::from_millis(30)).await;
    assert_eq!(
        local.put_calls.load(Ordering::SeqCst),
        local_puts_before,
        "local corruption failover must not call local read-repair"
    );
    assert_eq!(
        repl.stats().read_repairs_completed.load(Ordering::Relaxed),
        0
    );

    // Solo store (no peers) also increments `local_corruption`, rejects corrupt same-length bytes
    // without caching, and rejects corrupt inline payloads.
    let solo_repl = ReplicatedBlobStore::new(
        local.clone(),
        vec![],
        metadata,
        ReplicatedBlobStoreConfig {
            cache_capacity_bytes: 64 * 1024,
            integrity_verifier: Some(Arc::new(verify_git_blob_sha1)),
            ..ReplicatedBlobStoreConfig::default()
        },
    );
    assert!(matches!(
        solo_repl.get_blob_range_with_record(&record, 0, None).await,
        Err(StoreError::Corruption(_))
    ));
    assert_eq!(solo_repl.stats().local_hits.load(Ordering::Relaxed), 0);
    assert_eq!(
        solo_repl.stats().local_corruption.load(Ordering::Relaxed),
        1
    );
    assert!(!solo_repl.inner.cache.lock().unwrap().contains_key(&blob_id));

    let bad_inline_rec = BlobRecord {
        blob_id,
        content_size: corrupt_same_len.len() as u64,
        inline_content: Some(corrupt_same_len),
        primary_location: None,
        replicated_locations: vec![],
    };
    assert!(matches!(
        solo_repl
            .get_blob_range_with_record(&bad_inline_rec, 0, None)
            .await,
        Err(StoreError::Corruption(_))
    ));
}

#[tokio::test]
async fn large_file_fanout_tracks_local_corruption_without_copying_to_peers() {
    #[derive(Clone)]
    enum StreamOutcome {
        Missing,
        OpenErr(StoreError),
        Chunks(Vec<StoreResult<Bytes>>),
    }

    struct ScriptedStreamBlobStore {
        location: String,
        outcome: Mutex<StreamOutcome>,
    }

    #[async_trait]
    impl BlobStore for ScriptedStreamBlobStore {
        fn location_id(&self) -> &str {
            &self.location
        }

        async fn put_blob(&self, _blob_id: &[u8], _data: Bytes) -> StoreResult<()> {
            Ok(())
        }

        async fn get_blob(&self, _blob_id: &[u8]) -> StoreResult<Option<Bytes>> {
            Ok(None)
        }

        async fn has_blob(&self, _blob_id: &[u8]) -> StoreResult<bool> {
            Ok(false)
        }

        async fn get_blob_range_stream(
            self: Arc<Self>,
            _record: BlobRecord,
            _offset: u64,
            _length: Option<u64>,
        ) -> StoreResult<Option<tokio::sync::mpsc::Receiver<StoreResult<Bytes>>>> {
            let outcome = self.outcome.lock().unwrap().clone();
            match outcome {
                StreamOutcome::Missing => Ok(None),
                StreamOutcome::OpenErr(err) => Err(err),
                StreamOutcome::Chunks(chunks) => {
                    let (tx, rx) = tokio::sync::mpsc::channel(8);
                    tokio::spawn(async move {
                        for item in chunks {
                            if tx.send(item).await.is_err() {
                                return;
                            }
                        }
                    });
                    Ok(Some(rx))
                }
            }
        }
    }

    let local = Arc::new(ScriptedStreamBlobStore {
        location: "gs://local".to_string(),
        outcome: Mutex::new(StreamOutcome::OpenErr(StoreError::Corruption(
            "initial".into(),
        ))),
    });
    let peer = Arc::new(ScriptedBlobStore::new("gs://peer"));
    let metadata: Arc<dyn MetadataStore> = Arc::new(MemoryMetadataStore::new());
    metadata.register_project("proj", None).await.unwrap();

    let repl = ReplicatedBlobStore::new(
        local.clone(),
        vec![peer.clone()],
        metadata.clone(),
        ReplicatedBlobStoreConfig {
            async_write_fanout: true,
            ..ReplicatedBlobStoreConfig::default()
        },
    );

    let large_size = SMALL_BLOB_MAX_BYTES + 64 * 1024;
    let large_len = large_size as usize;
    let cases = [
        (
            "open corruption",
            vec![0xc1; 20],
            StreamOutcome::OpenErr(StoreError::Corruption("bad local checksum".into())),
            1u64,
        ),
        (
            "mid-stream chunk corruption",
            vec![0xc2; 20],
            StreamOutcome::Chunks(vec![
                Ok(Bytes::from(vec![0xaa; 4096])),
                Err(StoreError::Corruption(
                    "mid-stream checksum mismatch".into(),
                )),
            ]),
            1u64,
        ),
        (
            "truncated stream",
            vec![0xc3; 20],
            StreamOutcome::Chunks(vec![Ok(Bytes::from(vec![0xbb; 4096]))]),
            1u64,
        ),
        (
            "oversized stream",
            vec![0xc4; 20],
            StreamOutcome::Chunks(vec![
                Ok(Bytes::from(vec![0xcc; large_len])),
                Ok(Bytes::from_static(b"extra")),
            ]),
            1u64,
        ),
        (
            "open transient unavailable does not count as corruption",
            vec![0xc5; 20],
            StreamOutcome::OpenErr(StoreError::Unavailable("local 503".into())),
            0u64,
        ),
        (
            "mid-stream transient unavailable does not count as corruption",
            vec![0xc6; 20],
            StreamOutcome::Chunks(vec![
                Ok(Bytes::from(vec![0xdd; 4096])),
                Err(StoreError::Unavailable("mid-stream reset".into())),
            ]),
            0u64,
        ),
        (
            "missing local blob does not count as corruption",
            vec![0xc7; 20],
            StreamOutcome::Missing,
            0u64,
        ),
    ];

    let mut expected_corruptions = 0u64;
    for (label, blob_id, outcome, delta) in cases {
        metadata
            .put_blob_record(
                "proj",
                &BlobRecord {
                    blob_id: blob_id.clone(),
                    content_size: large_size,
                    inline_content: None,
                    primary_location: Some("gs://local".to_string()),
                    replicated_locations: vec!["gs://local".to_string()],
                },
            )
            .await
            .unwrap();
        *local.outcome.lock().unwrap() = outcome;

        repl.notify_blob_file_published(&blob_id, large_size).await;

        let deadline = Instant::now() + Duration::from_secs(5);
        while !repl.inner.fanouts_in_flight.lock().unwrap().is_empty() {
            assert!(
                Instant::now() < deadline,
                "{label}: timed out waiting for fan-out task to finish"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }

        expected_corruptions += delta;
        assert_eq!(
            repl.stats().local_corruption.load(Ordering::Relaxed),
            expected_corruptions,
            "{label}: unexpected local_corruption count"
        );
        assert_eq!(
            peer.put_calls.load(Ordering::SeqCst),
            0,
            "{label}: corrupt or failed local stream must not copy to peer"
        );
        assert_eq!(peer.get_blob(&blob_id).await.unwrap(), None);
        let rec = metadata
            .get_global_blob_record(&blob_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(rec.replicated_locations, vec!["gs://local".to_string()]);
    }
}

#[tokio::test]
async fn single_replica_retry_is_gated_on_peers_zero_budget_and_transient_unavailable() {
    let local = Arc::new(ScriptedBlobStore::new("gs://local"));
    let peer = Arc::new(ScriptedBlobStore::new("gs://peer"));
    let metadata: Arc<dyn MetadataStore> = Arc::new(MemoryMetadataStore::new());
    metadata.register_project("proj", None).await.unwrap();

    let blob_id = vec![0xd9; 20];
    let payload = Bytes::from_static(b"single-replica gating test");
    let record = BlobRecord {
        blob_id: blob_id.clone(),
        content_size: payload.len() as u64,
        inline_content: None,
        primary_location: Some("gs://local".to_string()),
        // Listing only an unconfigured peer still leaves local as the sole reachable replica.
        replicated_locations: vec![
            "gs://local".to_string(),
            "gs://unconfigured-peer".to_string(),
        ],
    };
    metadata.put_blob_record("proj", &record).await.unwrap();

    // 1. Solo ReplicatedBlobStore (no peers, zero budget): local Unavailable does NOT retry
    //    because single-bucket Cloud Storage clients keep SDK read retries enabled.
    let solo_repl = ReplicatedBlobStore::new(
        local.clone(),
        vec![],
        metadata.clone(),
        ReplicatedBlobStoreConfig::default(),
    );
    *local.fail_reads_after.lock().unwrap() = Some(StoreError::Unavailable("solo 503".into()));
    local.reset_read_counts();
    assert!(matches!(
        solo_repl.get_blob_range_with_record(&record, 0, None).await,
        Err(StoreError::Unavailable(_))
    ));
    assert_eq!(local.total_read_attempts(), 1);

    // 2. With peers configured and zero retry budget, a record with no configured peer retries
    //    local once on Unavailable (2 local attempts, 0 peer attempts, 0 visibility retries).
    let peer_repl = ReplicatedBlobStore::new(
        local.clone(),
        vec![peer.clone()],
        metadata,
        ReplicatedBlobStoreConfig::default(),
    );
    local.reset_read_counts();
    peer.reset_read_counts();
    assert!(matches!(
        peer_repl.get_blob_range_with_record(&record, 0, None).await,
        Err(StoreError::Unavailable(_))
    ));
    assert_eq!(local.total_read_attempts(), 2);
    assert_eq!(peer.total_read_attempts(), 0);
    assert_eq!(
        peer_repl
            .stats()
            .visibility_lag_retries
            .load(Ordering::Relaxed),
        0
    );

    // 3. Non-transient errors (Backend, Corruption, ResourceExhausted) and clean 404 misses
    //    never trigger the single-replica retry.
    for err in [
        StoreError::Backend("auth failure".into()),
        StoreError::Corruption("corrupt local".into()),
        StoreError::ResourceExhausted("429 quota".into()),
    ] {
        *local.fail_reads_after.lock().unwrap() = Some(err);
        local.reset_read_counts();
        assert!(
            peer_repl
                .get_blob_range_with_record(&record, 0, None)
                .await
                .is_err()
        );
        assert_eq!(local.total_read_attempts(), 1);
    }

    *local.fail_reads_after.lock().unwrap() = None;
    local.reset_read_counts();
    assert_eq!(
        peer_repl
            .get_blob_range_with_record(&record, 0, None)
            .await
            .unwrap(),
        None
    );
    assert_eq!(local.total_read_attempts(), 1);
}

#[tokio::test]
async fn single_replica_peer_retry_recovers_from_transient_unavailable_across_all_paths() {
    let local = Arc::new(ScriptedBlobStore::new("gs://local"));
    let peer1 = Arc::new(ScriptedBlobStore::new("gs://peer-1"));
    let peer2 = Arc::new(ScriptedBlobStore::new("gs://peer-2"));
    let metadata: Arc<dyn MetadataStore> = Arc::new(MemoryMetadataStore::new());
    metadata.register_project("proj", None).await.unwrap();

    // Configure two peers in the store to verify gating inspects per-record configured peer
    // candidates (== 1) rather than total configured peers.
    let repl = Arc::new(ReplicatedBlobStore::new(
        local.clone(),
        vec![peer1.clone(), peer2.clone()],
        metadata.clone(),
        ReplicatedBlobStoreConfig::default(),
    ));

    let make_sole_peer_record = |blob_id: Vec<u8>, content_size: u64| BlobRecord {
        blob_id,
        content_size,
        inline_content: None,
        primary_location: Some("gs://peer-1".to_string()),
        // Listing an unconfigured peer still leaves `gs://peer-1` as the sole configured peer.
        replicated_locations: vec![
            "gs://peer-1".to_string(),
            "gs://unconfigured-peer".to_string(),
        ],
    };

    // 1. `get_blob`: transient 503 on sole peer recovers on retry, counts 1 origin fallback,
    //    0 visibility retries, and preserves background read-repair after the clean local miss.
    let full_id = vec![0xe1; 20];
    let full_payload = Bytes::from_static(b"peer-only single-replica full payload");
    peer1
        .put_blob(&full_id, full_payload.clone())
        .await
        .unwrap();
    let full_rec = make_sole_peer_record(full_id.clone(), full_payload.len() as u64);
    metadata.put_blob_record("proj", &full_rec).await.unwrap();

    peer1.fail_next_read(StoreError::Unavailable("peer-1 transient 503".into()));
    local.reset_read_counts();
    peer1.reset_read_counts();
    peer2.reset_read_counts();
    assert_eq!(
        repl.get_blob(&full_id).await.unwrap(),
        Some(full_payload.clone())
    );
    assert_eq!(local.total_read_attempts(), 1);
    assert_eq!(peer1.total_read_attempts(), 2);
    assert_eq!(peer2.total_read_attempts(), 0);
    assert_eq!(repl.stats().origin_fallbacks.load(Ordering::Relaxed), 1);
    assert_eq!(
        repl.stats().visibility_lag_retries.load(Ordering::Relaxed),
        0
    );

    let deadline = Instant::now() + Duration::from_secs(5);
    while repl.stats().read_repairs_completed.load(Ordering::Relaxed) < 1 {
        assert!(
            Instant::now() < deadline,
            "timed out waiting for read-repair after retried peer hit"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(local.get_blob(&full_id).await.unwrap(), Some(full_payload));

    // 2. `get_blob_range` (partial range read on uncacheable small blob + large blob range).
    let range_id = vec![0xe2; 20];
    let range_payload = Bytes::from_static(b"0123456789abcdefghijklmnopqrstuvwxyz");
    peer1
        .put_blob(&range_id, range_payload.clone())
        .await
        .unwrap();
    let range_rec = make_sole_peer_record(range_id.clone(), range_payload.len() as u64);
    metadata.put_blob_record("proj", &range_rec).await.unwrap();

    peer1.fail_next_read(StoreError::Unavailable("peer-1 range 503".into()));
    local.reset_read_counts();
    peer1.reset_read_counts();
    assert_eq!(
        repl.get_blob_range(&range_id, 4, Some(8)).await.unwrap(),
        Some(range_payload.slice(4..12))
    );
    assert_eq!(local.total_read_attempts(), 1);
    assert_eq!(peer1.total_read_attempts(), 2);
    assert_eq!(peer2.total_read_attempts(), 0);
    assert_eq!(repl.stats().origin_fallbacks.load(Ordering::Relaxed), 2);

    let large_id = vec![0xe3; 20];
    let large_len = SMALL_BLOB_MAX_BYTES as usize + 128;
    let large_payload = Bytes::from(vec![0x5c; large_len]);
    peer1
        .put_blob(&large_id, large_payload.clone())
        .await
        .unwrap();
    let large_rec = make_sole_peer_record(large_id.clone(), large_len as u64);
    metadata.put_blob_record("proj", &large_rec).await.unwrap();

    peer1.fail_next_read(StoreError::Unavailable("peer-1 large range 503".into()));
    local.reset_read_counts();
    peer1.reset_read_counts();
    assert_eq!(
        repl.get_blob_range_with_record(&large_rec, 64, Some(32))
            .await
            .unwrap(),
        Some(large_payload.slice(64..96))
    );
    assert_eq!(local.total_read_attempts(), 1);
    assert_eq!(peer1.total_read_attempts(), 2);
    assert_eq!(peer2.total_read_attempts(), 0);
    assert_eq!(repl.stats().origin_fallbacks.load(Ordering::Relaxed), 3);

    // 3. `get_blob_range_stream` (large blob stream open hits `open_peer_stream` directly).
    peer1.fail_next_read(StoreError::Unavailable("peer-1 stream open 503".into()));
    local.reset_read_counts();
    peer1.reset_read_counts();
    let mut rx = repl
        .clone()
        .get_blob_range_stream(large_rec.clone(), 0, Some(96))
        .await
        .unwrap()
        .expect("retried stream from peer-1");
    let mut streamed = Vec::new();
    while let Some(chunk) = rx.recv().await {
        streamed.extend_from_slice(&chunk.unwrap());
    }
    assert_eq!(streamed.as_slice(), &large_payload[..96]);
    assert_eq!(local.total_read_attempts(), 1);
    assert_eq!(peer1.total_read_attempts(), 2);
    assert_eq!(peer2.total_read_attempts(), 0);
    assert_eq!(repl.stats().origin_fallbacks.load(Ordering::Relaxed), 4);

    // 4. `verify_eof` (streaming/ranged EOF probe at `offset == content_size`).
    let eof_id = vec![0xe4; 20];
    let eof_payload = Bytes::from_static(b"peer-only eof verification payload");
    peer1.put_blob(&eof_id, eof_payload.clone()).await.unwrap();
    let eof_rec = make_sole_peer_record(eof_id.clone(), eof_payload.len() as u64);

    peer1.fail_next_read(StoreError::Unavailable("peer-1 eof 503".into()));
    local.reset_read_counts();
    peer1.reset_read_counts();
    assert_eq!(
        repl.get_blob_range_with_record(&eof_rec, eof_rec.content_size, None)
            .await
            .unwrap(),
        Some(Bytes::new())
    );
    assert_eq!(local.total_read_attempts(), 1);
    assert_eq!(peer1.total_read_attempts(), 2);
    assert_eq!(peer2.total_read_attempts(), 0);

    peer1.fail_next_read(StoreError::Unavailable("peer-1 verify_eof 503".into()));
    local.reset_read_counts();
    peer1.reset_read_counts();
    assert!(repl.verify_eof_with_record(&eof_rec).await.unwrap());
    assert_eq!(local.total_read_attempts(), 1);
    assert_eq!(peer1.total_read_attempts(), 2);

    // 5. `has_blob`.
    let has_id = vec![0xe5; 20];
    let has_payload = Bytes::from_static(b"peer-only has_blob payload");
    peer1.put_blob(&has_id, has_payload.clone()).await.unwrap();
    let has_rec = make_sole_peer_record(has_id.clone(), has_payload.len() as u64);
    metadata.put_blob_record("proj", &has_rec).await.unwrap();

    peer1.fail_next_read(StoreError::Unavailable("peer-1 has_blob 503".into()));
    local.reset_read_counts();
    peer1.reset_read_counts();
    assert!(repl.has_blob(&has_id).await.unwrap());
    assert_eq!(local.total_read_attempts(), 1);
    assert_eq!(peer1.total_read_attempts(), 2);
    assert_eq!(peer2.total_read_attempts(), 0);

    // 6. Metadata also lists `gs://local`, yet local cleanly misses (404): sole configured peer
    //    candidate still gets one transient retry.
    let stale_local_id = vec![0xe6; 20];
    let stale_payload = Bytes::from_static(b"stale local location metadata payload");
    peer1
        .put_blob(&stale_local_id, stale_payload.clone())
        .await
        .unwrap();
    let stale_rec = BlobRecord {
        blob_id: stale_local_id.clone(),
        content_size: stale_payload.len() as u64,
        inline_content: None,
        primary_location: Some("gs://local".to_string()),
        replicated_locations: vec!["gs://local".to_string(), "gs://peer-1".to_string()],
    };
    metadata.put_blob_record("proj", &stale_rec).await.unwrap();

    peer1.fail_next_read(StoreError::Unavailable("peer-1 stale-local 503".into()));
    local.reset_read_counts();
    peer1.reset_read_counts();
    assert_eq!(
        repl.get_blob_range_with_record(&stale_rec, 0, Some(10))
            .await
            .unwrap(),
        Some(stale_payload.slice(..10))
    );
    assert_eq!(local.total_read_attempts(), 1);
    assert_eq!(peer1.total_read_attempts(), 2);
    assert_eq!(
        repl.stats().visibility_lag_retries.load(Ordering::Relaxed),
        0
    );
}

#[tokio::test]
async fn single_replica_peer_retry_respects_gating_limits_and_error_semantics() {
    let local = Arc::new(ScriptedBlobStore::new("gs://local"));
    let peer1 = Arc::new(ScriptedBlobStore::new("gs://peer-1"));
    let peer2 = Arc::new(ScriptedBlobStore::new("gs://peer-2"));
    let metadata: Arc<dyn MetadataStore> = Arc::new(MemoryMetadataStore::new());
    metadata.register_project("proj", None).await.unwrap();

    let repl = Arc::new(ReplicatedBlobStore::new(
        local.clone(),
        vec![peer1.clone(), peer2.clone()],
        metadata.clone(),
        ReplicatedBlobStoreConfig::default(),
    ));

    let small_len = 32u64;
    let large_len = SMALL_BLOB_MAX_BYTES + 64;

    let sole_small_id = vec![0xf0; 20];
    let sole_small_rec = BlobRecord {
        blob_id: sole_small_id.clone(),
        content_size: small_len,
        inline_content: None,
        primary_location: Some("gs://peer-1".to_string()),
        replicated_locations: vec!["gs://peer-1".to_string()],
    };
    metadata
        .put_blob_record("proj", &sole_small_rec)
        .await
        .unwrap();

    let sole_large_id = vec![0xf1; 20];
    let sole_large_rec = BlobRecord {
        blob_id: sole_large_id.clone(),
        content_size: large_len,
        inline_content: None,
        primary_location: Some("gs://peer-1".to_string()),
        replicated_locations: vec!["gs://peer-1".to_string()],
    };
    metadata
        .put_blob_record("proj", &sole_large_rec)
        .await
        .unwrap();

    let two_peer_small_id = vec![0xf2; 20];
    let two_peer_small_rec = BlobRecord {
        blob_id: two_peer_small_id.clone(),
        content_size: small_len,
        inline_content: None,
        primary_location: Some("gs://peer-1".to_string()),
        replicated_locations: vec!["gs://peer-1".to_string(), "gs://peer-2".to_string()],
    };
    metadata
        .put_blob_record("proj", &two_peer_small_rec)
        .await
        .unwrap();

    let two_peer_large_id = vec![0xf3; 20];
    let two_peer_large_rec = BlobRecord {
        blob_id: two_peer_large_id.clone(),
        content_size: large_len,
        inline_content: None,
        primary_location: Some("gs://peer-1".to_string()),
        replicated_locations: vec!["gs://peer-1".to_string(), "gs://peer-2".to_string()],
    };
    metadata
        .put_blob_record("proj", &two_peer_large_rec)
        .await
        .unwrap();

    // 1. Persistent Unavailable retries at most once (2 total peer attempts, 1 local attempt).
    *peer1.fail_reads_after.lock().unwrap() =
        Some(StoreError::Unavailable("persistent peer-1 503".into()));
    local.reset_read_counts();
    peer1.reset_read_counts();
    peer2.reset_read_counts();

    assert!(matches!(
        repl.get_blob(&sole_small_id).await,
        Err(StoreError::Unavailable(_))
    ));
    assert!(matches!(
        repl.get_blob_range_with_record(&sole_large_rec, 16, Some(32))
            .await,
        Err(StoreError::Unavailable(_))
    ));
    assert!(matches!(
        repl.clone()
            .get_blob_range_stream(sole_large_rec.clone(), 0, Some(64))
            .await,
        Err(StoreError::Unavailable(_))
    ));
    assert!(matches!(
        repl.verify_eof_with_record(&sole_small_rec).await,
        Err(StoreError::Unavailable(_))
    ));
    assert!(matches!(
        repl.has_blob(&sole_small_id).await,
        Err(StoreError::Unavailable(_))
    ));
    assert_eq!(local.total_read_attempts(), 5);
    assert_eq!(peer1.total_read_attempts(), 10);
    assert_eq!(peer2.total_read_attempts(), 0);
    assert_eq!(
        repl.stats().visibility_lag_retries.load(Ordering::Relaxed),
        0
    );

    // 2. Transient Unavailable followed by clean 404 on retry clears the stale transient error.
    *peer1.fail_reads_after.lock().unwrap() = None;
    local.reset_read_counts();
    peer1.reset_read_counts();

    peer1.fail_next_read(StoreError::Unavailable("transient 503".into()));
    assert_eq!(repl.get_blob(&sole_small_id).await.unwrap(), None);
    peer1.fail_next_read(StoreError::Unavailable("transient 503".into()));
    assert_eq!(
        repl.get_blob_range_with_record(&sole_large_rec, 16, Some(32))
            .await
            .unwrap(),
        None
    );
    peer1.fail_next_read(StoreError::Unavailable("transient 503".into()));
    assert!(
        repl.clone()
            .get_blob_range_stream(sole_large_rec.clone(), 0, Some(64))
            .await
            .unwrap()
            .is_none()
    );
    peer1.fail_next_read(StoreError::Unavailable("transient 503".into()));
    assert!(!repl.verify_eof_with_record(&sole_small_rec).await.unwrap());
    peer1.fail_next_read(StoreError::Unavailable("transient 503".into()));
    assert!(!repl.has_blob(&sole_small_id).await.unwrap());
    assert_eq!(local.total_read_attempts(), 5);
    assert_eq!(peer1.total_read_attempts(), 10);

    // 3. Non-transient peer errors and clean 404 misses never trigger single-replica peer retry.
    for err in [
        StoreError::PermissionDenied("peer denied".into()),
        StoreError::Backend("peer backend error".into()),
        StoreError::Corruption("peer corrupt".into()),
        StoreError::ResourceExhausted("peer 429".into()),
    ] {
        *peer1.fail_reads_after.lock().unwrap() = Some(err);
        local.reset_read_counts();
        peer1.reset_read_counts();

        assert!(repl.get_blob(&sole_small_id).await.is_err());
        assert!(
            repl.get_blob_range_with_record(&sole_large_rec, 16, Some(32))
                .await
                .is_err()
        );
        assert!(
            repl.clone()
                .get_blob_range_stream(sole_large_rec.clone(), 0, Some(64))
                .await
                .is_err()
        );
        assert!(repl.verify_eof_with_record(&sole_small_rec).await.is_err());
        assert!(repl.has_blob(&sole_small_id).await.is_err());
        assert_eq!(local.total_read_attempts(), 5);
        assert_eq!(peer1.total_read_attempts(), 5);
    }

    *peer1.fail_reads_after.lock().unwrap() = None;
    local.reset_read_counts();
    peer1.reset_read_counts();
    assert_eq!(repl.get_blob(&sole_small_id).await.unwrap(), None);
    assert_eq!(
        repl.get_blob_range_with_record(&sole_large_rec, 16, Some(32))
            .await
            .unwrap(),
        None
    );
    assert!(
        repl.clone()
            .get_blob_range_stream(sole_large_rec.clone(), 0, Some(64))
            .await
            .unwrap()
            .is_none()
    );
    assert!(!repl.verify_eof_with_record(&sole_small_rec).await.unwrap());
    assert!(!repl.has_blob(&sole_small_id).await.unwrap());
    assert_eq!(local.total_read_attempts(), 5);
    assert_eq!(peer1.total_read_attempts(), 5);

    // 4. Two configured peer candidates never trigger single-replica peer retry, whether peer-2
    //    returns Unavailable or cleanly misses (404).
    for peer2_err in [Some(StoreError::Unavailable("peer-2 503".into())), None] {
        *peer1.fail_reads_after.lock().unwrap() =
            Some(StoreError::Unavailable("peer-1 503".into()));
        *peer2.fail_reads_after.lock().unwrap() = peer2_err;
        local.reset_read_counts();
        peer1.reset_read_counts();
        peer2.reset_read_counts();

        assert!(matches!(
            repl.get_blob(&two_peer_small_id).await,
            Err(StoreError::Unavailable(_))
        ));
        assert!(matches!(
            repl.get_blob_range_with_record(&two_peer_large_rec, 16, Some(32))
                .await,
            Err(StoreError::Unavailable(_))
        ));
        assert!(matches!(
            repl.clone()
                .get_blob_range_stream(two_peer_large_rec.clone(), 0, Some(64))
                .await,
            Err(StoreError::Unavailable(_))
        ));
        assert!(matches!(
            repl.verify_eof_with_record(&two_peer_small_rec).await,
            Err(StoreError::Unavailable(_))
        ));
        assert!(matches!(
            repl.has_blob(&two_peer_small_id).await,
            Err(StoreError::Unavailable(_))
        ));
        assert_eq!(local.total_read_attempts(), 5);
        assert_eq!(peer1.total_read_attempts(), 5);
        assert_eq!(peer2.total_read_attempts(), 5);
    }

    // 5. Local error (not clean miss) never triggers single-replica peer retry.
    *peer2.fail_reads_after.lock().unwrap() = None;
    *local.fail_reads_after.lock().unwrap() = Some(StoreError::Unavailable("local 503".into()));
    *peer1.fail_reads_after.lock().unwrap() = Some(StoreError::Unavailable("peer-1 503".into()));
    local.reset_read_counts();
    peer1.reset_read_counts();

    assert!(matches!(
        repl.get_blob(&sole_small_id).await,
        Err(StoreError::Unavailable(_))
    ));
    assert!(matches!(
        repl.get_blob_range_with_record(&sole_large_rec, 16, Some(32))
            .await,
        Err(StoreError::Unavailable(_))
    ));
    assert!(matches!(
        repl.clone()
            .get_blob_range_stream(sole_large_rec.clone(), 0, Some(64))
            .await,
        Err(StoreError::Unavailable(_))
    ));
    assert!(matches!(
        repl.verify_eof_with_record(&sole_small_rec).await,
        Err(StoreError::Unavailable(_))
    ));
    assert!(matches!(
        repl.has_blob(&sole_small_id).await,
        Err(StoreError::Unavailable(_))
    ));
    assert_eq!(local.total_read_attempts(), 5);
    assert_eq!(peer1.total_read_attempts(), 5);

    // Local Corruption + sole-peer Unavailable also never retries peer (neither local_clean_miss
    // nor has_only_transient holds).
    *local.fail_reads_after.lock().unwrap() = Some(StoreError::Corruption("local corrupt".into()));
    local.reset_read_counts();
    peer1.reset_read_counts();

    assert!(matches!(
        repl.get_blob(&sole_small_id).await,
        Err(StoreError::Unavailable(_))
    ));
    assert!(matches!(
        repl.get_blob_range_with_record(&sole_large_rec, 16, Some(32))
            .await,
        Err(StoreError::Unavailable(_))
    ));
    assert!(matches!(
        repl.clone()
            .get_blob_range_stream(sole_large_rec.clone(), 0, Some(64))
            .await,
        Err(StoreError::Unavailable(_))
    ));
    assert!(matches!(
        repl.verify_eof_with_record(&sole_small_rec).await,
        Err(StoreError::Unavailable(_))
    ));
    assert_eq!(local.total_read_attempts(), 4);
    assert_eq!(peer1.total_read_attempts(), 4);

    // 6. Non-zero `replication_retry_budget` disables single-replica peer retry so VisibilityRetry
    //    remains the single retry loop.
    let budgeted_repl = ReplicatedBlobStore::new(
        local,
        vec![peer1],
        metadata,
        ReplicatedBlobStoreConfig {
            replication_retry_budget: Duration::from_millis(100),
            ..ReplicatedBlobStoreConfig::default()
        },
    );
    let mut transient_err = AttemptErrors::default();
    transient_err.record(StoreError::Unavailable("peer-1 503".into()));
    assert!(!budgeted_repl.inner.should_retry_single_replica_peer(
        &sole_small_rec,
        true,
        &transient_err
    ));
}

#[test]
fn max_blob_size_bytes_delegates_to_local_store() {
    let metadata: Arc<dyn MetadataStore> = Arc::new(MemoryMetadataStore::new());

    let capped_local: Arc<dyn BlobStore> = Arc::new(MemoryBlobStore::with_location("gs://mem"));
    let dir = tempfile::tempdir().unwrap();
    let uncapped_fs: Arc<dyn BlobStore> = Arc::new(
        crate::store::LocalFsBlobStore::open_with_location_id(dir.path(), "gs://fs").unwrap(),
    );

    assert_eq!(
        capped_local.max_blob_size_bytes(),
        Some(crate::store::DEFAULT_STREAM_MEMORY_BUDGET_BYTES as u64)
    );
    assert_eq!(uncapped_fs.max_blob_size_bytes(), None);

    let repl_capped = ReplicatedBlobStore::new(
        capped_local.clone(),
        vec![uncapped_fs.clone()],
        metadata.clone(),
        ReplicatedBlobStoreConfig::default(),
    );
    assert_eq!(
        repl_capped.max_blob_size_bytes(),
        Some(crate::store::DEFAULT_STREAM_MEMORY_BUDGET_BYTES as u64)
    );

    let repl_uncapped = ReplicatedBlobStore::new(
        uncapped_fs,
        vec![capped_local],
        metadata,
        ReplicatedBlobStoreConfig::default(),
    );
    assert_eq!(repl_uncapped.max_blob_size_bytes(), None);
}

#[tokio::test(flavor = "current_thread")]
async fn singleflight_leader_timeout_clears_inflight_and_allows_fresh_leader() {
    struct StallOnceBlobStore {
        calls: AtomicU64,
        payload: Bytes,
    }

    #[async_trait]
    impl BlobStore for StallOnceBlobStore {
        fn location_id(&self) -> &str {
            "gs://stalling-local"
        }

        async fn put_blob(&self, _blob_id: &[u8], _data: Bytes) -> StoreResult<()> {
            Ok(())
        }

        async fn get_blob(&self, _blob_id: &[u8]) -> StoreResult<Option<Bytes>> {
            let attempt = self.calls.fetch_add(1, Ordering::SeqCst);
            if attempt == 0 {
                std::future::pending::<()>().await;
            }
            Ok(Some(self.payload.clone()))
        }

        async fn has_blob(&self, _blob_id: &[u8]) -> StoreResult<bool> {
            Ok(true)
        }
    }

    let payload = Bytes::from_static(b"recovered after singleflight timeout");
    let blob_id = crate::hash_utils::try_compute_git_blob_hash(&payload).unwrap();
    let local = Arc::new(StallOnceBlobStore {
        calls: AtomicU64::new(0),
        payload: payload.clone(),
    });
    let metadata: Arc<dyn MetadataStore> = Arc::new(MemoryMetadataStore::new());
    let repl = Arc::new(
        ReplicatedBlobStore::new(
            local.clone(),
            vec![],
            metadata,
            ReplicatedBlobStoreConfig::default(),
        )
        .with_singleflight_fetch_timeout(Duration::from_millis(20)),
    );

    // Poll both callers once on the current-thread runtime before yielding so caller 1 inserts
    // the inflight entry and caller 2 deterministically coalesces before the spawned leader task
    // starts its timeout timer (no wall-clock race).
    let mut fut1 = Box::pin(repl.get_blob(&blob_id));
    assert!(futures::poll!(&mut fut1).is_pending());
    let mut fut2 = Box::pin(repl.get_blob(&blob_id));
    assert!(futures::poll!(&mut fut2).is_pending());
    assert_eq!(
        repl.stats().singleflight_coalesced.load(Ordering::Relaxed),
        1
    );

    let (res1, res2) = tokio::join!(fut1, fut2);
    for res in [res1, res2] {
        match res {
            Err(StoreError::Unavailable(msg)) => {
                assert!(msg.contains("timed out"), "unexpected error: {msg}");
            }
            other => panic!("expected StoreError::Unavailable on timeout, got {other:?}"),
        }
    }
    assert_eq!(local.calls.load(Ordering::SeqCst), 1);
    assert!(
        repl.inner.inflight.lock().unwrap().is_empty(),
        "inflight entry must be cleared after timeout"
    );

    // A later read must start a fresh leader and succeed.
    let recovered = repl.get_blob(&blob_id).await.unwrap();
    assert_eq!(recovered, Some(payload));
    assert_eq!(local.calls.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn large_file_fanout_skips_peer_on_sha1_mismatch_and_counts_corruption() {
    let spill_dir = tempfile::tempdir().unwrap();
    let local_dir = tempfile::tempdir().unwrap();
    let local = Arc::new(
        crate::store::LocalFsBlobStore::open_with_location_id(local_dir.path(), "gs://local")
            .unwrap(),
    );
    let peer = Arc::new(ScriptedBlobStore::new("gs://peer"));
    let metadata: Arc<dyn MetadataStore> = Arc::new(MemoryMetadataStore::new());
    metadata.register_project("proj", None).await.unwrap();

    let repl = ReplicatedBlobStore::new(
        local.clone(),
        vec![peer.clone()],
        metadata.clone(),
        ReplicatedBlobStoreConfig {
            async_write_fanout: true,
            integrity_verifier: Some(Arc::new(verify_git_blob_sha1)),
            spill_dir: Some(spill_dir.path().to_path_buf()),
            ..ReplicatedBlobStoreConfig::default()
        },
    );

    let authentic: Vec<u8> = (0..(SMALL_BLOB_MAX_BYTES as usize + 16 * 1024))
        .map(|i| ((i * 31 + 7) & 0xff) as u8)
        .collect();
    let blob_id = crate::hash_utils::try_compute_git_blob_hash(&authentic).unwrap();
    let mut corrupt = authentic.clone();
    corrupt[0] ^= 0xff;
    assert_eq!(corrupt.len(), authentic.len());

    local
        .put_blob(&blob_id, Bytes::from(corrupt))
        .await
        .unwrap();
    metadata
        .put_blob_record(
            "proj",
            &BlobRecord {
                blob_id: blob_id.clone(),
                content_size: authentic.len() as u64,
                inline_content: None,
                primary_location: Some("gs://local".to_string()),
                replicated_locations: vec!["gs://local".to_string()],
            },
        )
        .await
        .unwrap();

    let initial_spill_permits = repl.inner.spill_budget.available_permits();
    repl.notify_blob_file_published(&blob_id, authentic.len() as u64)
        .await;

    let deadline = Instant::now() + Duration::from_secs(5);
    while !repl.inner.fanouts_in_flight.lock().unwrap().is_empty()
        || repl.inner.spill_budget.available_permits() != initial_spill_permits
    {
        assert!(Instant::now() < deadline, "timed out waiting for fan-out");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    assert_eq!(
        repl.inner.spill_budget.available_permits(),
        initial_spill_permits,
        "spill permits must return to initial count after SHA-1 mismatch"
    );

    assert_eq!(repl.stats().local_corruption.load(Ordering::Relaxed), 1);
    assert_eq!(peer.put_calls.load(Ordering::SeqCst), 0);
    assert_eq!(peer.get_blob(&blob_id).await.unwrap(), None);
    assert_eq!(
        std::fs::read_dir(spill_dir.path()).unwrap().count(),
        0,
        "temp file must be unlinked after SHA-1 mismatch"
    );
}

#[tokio::test]
async fn large_file_fanout_stages_in_configured_spill_dir_and_respects_budget() {
    struct RecordingFilePeer {
        observed_parents: Mutex<Vec<std::path::PathBuf>>,
        uploaded_ids: Mutex<Vec<Vec<u8>>>,
        hold_gate: Option<(Arc<tokio::sync::Notify>, Arc<tokio::sync::Notify>)>,
    }

    #[async_trait]
    impl BlobStore for RecordingFilePeer {
        fn location_id(&self) -> &str {
            "gs://peer-recording"
        }

        async fn put_blob(&self, _blob_id: &[u8], _data: Bytes) -> StoreResult<()> {
            Ok(())
        }

        async fn put_blob_from_file(
            &self,
            blob_id: &[u8],
            temp_path: &std::path::Path,
            _size: u64,
        ) -> StoreResult<()> {
            if let Some(parent) = temp_path.parent() {
                self.observed_parents
                    .lock()
                    .unwrap()
                    .push(parent.to_path_buf());
            }
            if let Some((entered, release)) = &self.hold_gate {
                entered.notify_one();
                release.notified().await;
            }
            self.uploaded_ids.lock().unwrap().push(blob_id.to_vec());
            Ok(())
        }

        async fn get_blob(&self, _blob_id: &[u8]) -> StoreResult<Option<Bytes>> {
            Ok(None)
        }

        async fn has_blob(&self, _blob_id: &[u8]) -> StoreResult<bool> {
            Ok(false)
        }
    }

    let spill_dir = tempfile::tempdir().unwrap();
    let local_dir = tempfile::tempdir().unwrap();
    let local = Arc::new(
        crate::store::LocalFsBlobStore::open_with_location_id(local_dir.path(), "gs://local")
            .unwrap(),
    );
    let entered = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let peer = Arc::new(RecordingFilePeer {
        observed_parents: Mutex::new(Vec::new()),
        uploaded_ids: Mutex::new(Vec::new()),
        hold_gate: Some((entered.clone(), release.clone())),
    });
    let metadata: Arc<dyn MetadataStore> = Arc::new(MemoryMetadataStore::new());
    metadata.register_project("proj", None).await.unwrap();

    // Budget fits exactly one large blob (~1.06 MiB) at a time, not two concurrently.
    let blob_len = SMALL_BLOB_MAX_BYTES as usize + 64 * 1024;
    let payload_a: Vec<u8> = (0..blob_len).map(|i| ((i * 13 + 1) & 0xff) as u8).collect();
    let payload_b: Vec<u8> = (0..blob_len).map(|i| ((i * 17 + 5) & 0xff) as u8).collect();
    let id_a = crate::hash_utils::try_compute_git_blob_hash(&payload_a).unwrap();
    let id_b = crate::hash_utils::try_compute_git_blob_hash(&payload_b).unwrap();

    for (id, payload) in [(&id_a, payload_a), (&id_b, payload_b)] {
        local.put_blob(id, Bytes::from(payload)).await.unwrap();
        metadata
            .put_blob_record(
                "proj",
                &BlobRecord {
                    blob_id: id.clone(),
                    content_size: blob_len as u64,
                    inline_content: None,
                    primary_location: Some("gs://local".to_string()),
                    replicated_locations: vec!["gs://local".to_string()],
                },
            )
            .await
            .unwrap();
    }

    let repl = ReplicatedBlobStore::new(
        local,
        vec![peer.clone()],
        metadata,
        ReplicatedBlobStoreConfig {
            async_write_fanout: true,
            integrity_verifier: Some(Arc::new(verify_git_blob_sha1)),
            spill_dir: Some(spill_dir.path().to_path_buf()),
            spill_budget_bytes: blob_len as u64,
            ..ReplicatedBlobStoreConfig::default()
        },
    );

    let initial_spill_permits = repl.inner.spill_budget.available_permits();
    repl.notify_blob_file_published(&id_a, blob_len as u64)
        .await;
    entered.notified().await;
    assert_eq!(repl.inner.spill_budget.available_permits(), 0);

    // While blob A holds the full spill budget, blob B must be skipped rather than staged.
    repl.notify_blob_file_published(&id_b, blob_len as u64)
        .await;
    assert_eq!(repl.inner.fanouts_in_flight.lock().unwrap().len(), 1);

    release.notify_one();
    let deadline = Instant::now() + Duration::from_secs(5);
    while !repl.inner.fanouts_in_flight.lock().unwrap().is_empty()
        || repl.inner.spill_budget.available_permits() != initial_spill_permits
    {
        assert!(Instant::now() < deadline, "timed out waiting for fan-out A");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    assert_eq!(
        repl.inner.spill_budget.available_permits(),
        initial_spill_permits,
        "spill permits must return to initial count once fan-out finishes"
    );

    assert_eq!(
        *peer.observed_parents.lock().unwrap(),
        vec![spill_dir.path().to_path_buf()],
        "large-file fan-out must stage temp files in the configured spill_dir"
    );
    assert_eq!(*peer.uploaded_ids.lock().unwrap(), vec![id_a]);
    assert_eq!(repl.stats().local_corruption.load(Ordering::Relaxed), 0);
    assert_eq!(
        std::fs::read_dir(spill_dir.path()).unwrap().count(),
        0,
        "staged temp file must be unlinked once fan-out finishes"
    );
}

#[tokio::test]
async fn large_blob_ranged_reads_and_zero_capacity_cache_do_not_inflate_cache_misses() {
    let local = Arc::new(ScriptedBlobStore::new("gs://local"));
    let metadata: Arc<dyn MetadataStore> = Arc::new(MemoryMetadataStore::new());
    metadata.register_project("proj", None).await.unwrap();

    let large_id = vec![0xf1; 20];
    let large_len = SMALL_BLOB_MAX_BYTES as usize + 128 * 1024;
    let large_payload = Bytes::from(vec![0x42; large_len]);
    local.put_blob(&large_id, large_payload).await.unwrap();
    let large_rec = BlobRecord {
        blob_id: large_id,
        content_size: large_len as u64,
        inline_content: None,
        primary_location: Some("gs://local".to_string()),
        replicated_locations: vec!["gs://local".to_string()],
    };
    metadata.put_blob_record("proj", &large_rec).await.unwrap();

    // Enabled cache: ranged and full reads of a >SMALL_BLOB_MAX_BYTES blob must not
    // increment `cache_misses` because large blobs are never cached in RAM.
    let repl = ReplicatedBlobStore::new(
        local.clone(),
        vec![],
        metadata.clone(),
        ReplicatedBlobStoreConfig {
            cache_capacity_bytes: 2 * 1024 * 1024,
            ..Default::default()
        },
    );
    for chunk_idx in 0..4u64 {
        let offset = chunk_idx * 256 * 1024;
        let got = repl
            .get_blob_range_with_record(&large_rec, offset, Some(64 * 1024))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(got.len(), 64 * 1024);
    }
    let full = repl
        .get_blob_range_with_record(&large_rec, 0, None)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(full.len(), large_len);
    assert_eq!(repl.stats().cache_hits.load(Ordering::Relaxed), 0);
    assert_eq!(repl.stats().cache_misses.load(Ordering::Relaxed), 0);

    // Disabled cache (`cache_capacity_bytes == 0`): even small blobs must not record
    // cache misses.
    let small_id = vec![0xf2; 20];
    let small_payload = Bytes::from_static(b"small uncached blob");
    local
        .put_blob(&small_id, small_payload.clone())
        .await
        .unwrap();
    let small_rec = BlobRecord {
        blob_id: small_id,
        content_size: small_payload.len() as u64,
        inline_content: None,
        primary_location: Some("gs://local".to_string()),
        replicated_locations: vec!["gs://local".to_string()],
    };
    metadata.put_blob_record("proj", &small_rec).await.unwrap();

    let no_cache_repl = ReplicatedBlobStore::new(
        local,
        vec![],
        metadata,
        ReplicatedBlobStoreConfig {
            cache_capacity_bytes: 0,
            ..Default::default()
        },
    );
    assert_eq!(
        no_cache_repl
            .get_blob_range_with_record(&small_rec, 0, None)
            .await
            .unwrap(),
        Some(small_payload)
    );
    assert_eq!(no_cache_repl.stats().cache_hits.load(Ordering::Relaxed), 0);
    assert_eq!(
        no_cache_repl.stats().cache_misses.load(Ordering::Relaxed),
        0
    );
}

#[tokio::test]
async fn small_blob_exceeding_cache_capacity_does_not_inflate_cache_misses() {
    let local = Arc::new(ScriptedBlobStore::new("gs://local"));
    let metadata: Arc<dyn MetadataStore> = Arc::new(MemoryMetadataStore::new());
    metadata.register_project("proj", None).await.unwrap();

    let blob_id = vec![0xf3; 20];
    let payload = Bytes::from(vec![0x5a; 256]);
    local.put_blob(&blob_id, payload.clone()).await.unwrap();
    let record = BlobRecord {
        blob_id: blob_id.clone(),
        content_size: payload.len() as u64,
        inline_content: None,
        primary_location: Some("gs://local".to_string()),
        replicated_locations: vec!["gs://local".to_string()],
    };
    metadata.put_blob_record("proj", &record).await.unwrap();

    // Test both a capacity smaller than payload bytes and a capacity equal to payload bytes
    // (where key + LRU entry overhead still makes the blob uncacheable).
    let exact_cost = entry_cost_bytes(&blob_id, &payload);
    for capacity in [64usize, payload.len(), exact_cost.saturating_sub(1)] {
        let repl = ReplicatedBlobStore::new(
            local.clone(),
            vec![],
            metadata.clone(),
            ReplicatedBlobStoreConfig {
                cache_capacity_bytes: capacity,
                ..Default::default()
            },
        );
        for _ in 0..2 {
            assert_eq!(
                repl.get_blob_range_with_record(&record, 0, None)
                    .await
                    .unwrap(),
                Some(payload.clone())
            );
        }
        assert_eq!(
            repl.stats().cache_hits.load(Ordering::Relaxed),
            0,
            "capacity={capacity}"
        );
        assert_eq!(
            repl.stats().cache_misses.load(Ordering::Relaxed),
            0,
            "uncacheable blob with capacity={capacity} must not increment cache_misses"
        );
    }

    // At exact entry cost, the first read records 1 miss and the second records 1 hit.
    let fitting = ReplicatedBlobStore::new(
        local,
        vec![],
        metadata,
        ReplicatedBlobStoreConfig {
            cache_capacity_bytes: exact_cost,
            ..Default::default()
        },
    );
    assert_eq!(
        fitting
            .get_blob_range_with_record(&record, 0, None)
            .await
            .unwrap(),
        Some(payload.clone())
    );
    assert_eq!(
        fitting
            .get_blob_range_with_record(&record, 0, None)
            .await
            .unwrap(),
        Some(payload)
    );
    assert_eq!(fitting.stats().cache_misses.load(Ordering::Relaxed), 1);
    assert_eq!(fitting.stats().cache_hits.load(Ordering::Relaxed), 1);
}

#[tokio::test]
async fn local_deadline_exceeded_short_circuits_without_peer_fallback_or_retries() {
    let local = Arc::new(ScriptedBlobStore::new("gs://local"));
    let peer = Arc::new(ScriptedBlobStore::new("gs://peer"));
    let metadata: Arc<dyn MetadataStore> = Arc::new(MemoryMetadataStore::new());
    metadata.register_project("proj", None).await.unwrap();

    let large_id = vec![0xd4; 20];
    let large_len = SMALL_BLOB_MAX_BYTES as usize + 128;
    let large_payload = Bytes::from(vec![0x3c; large_len]);
    peer.put_blob(&large_id, large_payload).await.unwrap();
    let large_rec = BlobRecord {
        blob_id: large_id.clone(),
        content_size: large_len as u64,
        inline_content: None,
        primary_location: Some("gs://peer".to_string()),
        replicated_locations: vec!["gs://local".to_string(), "gs://peer".to_string()],
    };
    metadata.put_blob_record("proj", &large_rec).await.unwrap();

    let small_id = vec![0xd5; 20];
    let small_payload = Bytes::from_static(b"small peer payload");
    peer.put_blob(&small_id, small_payload.clone())
        .await
        .unwrap();
    let small_rec = BlobRecord {
        blob_id: small_id.clone(),
        content_size: small_payload.len() as u64,
        inline_content: None,
        primary_location: Some("gs://peer".to_string()),
        replicated_locations: vec!["gs://local".to_string(), "gs://peer".to_string()],
    };
    metadata.put_blob_record("proj", &small_rec).await.unwrap();

    *local.fail_reads_after.lock().unwrap() = Some(StoreError::DeadlineExceeded(
        "local store deadline exceeded".into(),
    ));

    let repl = Arc::new(ReplicatedBlobStore::new(
        local.clone(),
        vec![peer.clone()],
        metadata,
        ReplicatedBlobStoreConfig {
            cache_capacity_bytes: 64 * 1024,
            replication_retry_budget: Duration::from_millis(200),
            initial_retry_backoff: Duration::from_millis(10),
            async_write_fanout: false,
            integrity_verifier: None,
            ..ReplicatedBlobStoreConfig::default()
        },
    ));

    // 1. `read_local` (large ranged read + small full read).
    assert!(matches!(
        repl.get_blob_range_with_record(&large_rec, 0, Some(64))
            .await,
        Err(StoreError::DeadlineExceeded(_))
    ));
    assert!(matches!(
        repl.get_blob(&small_id).await,
        Err(StoreError::DeadlineExceeded(_))
    ));

    // 2. `open_local_stream` (large stream read).
    assert!(matches!(
        Arc::clone(&repl)
            .get_blob_range_stream(large_rec.clone(), 0, Some(64))
            .await,
        Err(StoreError::DeadlineExceeded(_))
    ));

    // 3. `verify_eof_local` (EOF check at offset == content_size).
    assert!(matches!(
        repl.verify_eof_with_record(&large_rec).await,
        Err(StoreError::DeadlineExceeded(_))
    ));

    // 4. `has_blob_local`.
    assert!(matches!(
        repl.has_blob(&large_id).await,
        Err(StoreError::DeadlineExceeded(_))
    ));

    assert_eq!(peer.full_read_calls.load(Ordering::SeqCst), 0);
    assert_eq!(peer.range_read_calls.load(Ordering::SeqCst), 0);
    assert_eq!(peer.has_blob_calls.load(Ordering::SeqCst), 0);
    assert_eq!(repl.stats().origin_fallbacks.load(Ordering::Relaxed), 0);
    assert_eq!(
        repl.stats().visibility_lag_retries.load(Ordering::Relaxed),
        0
    );

    // An already-expired RPC deadline fails fast before touching either local or peer.
    *local.fail_reads_after.lock().unwrap() = None;
    let local_reads_before = local.full_read_calls.load(Ordering::SeqCst)
        + local.range_read_calls.load(Ordering::SeqCst)
        + local.has_blob_calls.load(Ordering::SeqCst);
    let expired = std::time::Instant::now()
        .checked_sub(Duration::from_millis(10))
        .unwrap_or_else(std::time::Instant::now);
    crate::resilience::with_rpc_deadline(Some(expired), async {
        assert!(matches!(
            repl.get_blob_range_with_record(&large_rec, 0, Some(64))
                .await,
            Err(StoreError::DeadlineExceeded(_))
        ));
        assert!(matches!(
            Arc::clone(&repl)
                .get_blob_range_stream(large_rec.clone(), 0, Some(64))
                .await,
            Err(StoreError::DeadlineExceeded(_))
        ));
        assert!(matches!(
            repl.verify_eof_with_record(&large_rec).await,
            Err(StoreError::DeadlineExceeded(_))
        ));
        assert!(matches!(
            repl.has_blob(&large_id).await,
            Err(StoreError::DeadlineExceeded(_))
        ));
    })
    .await;
    let local_reads_after = local.full_read_calls.load(Ordering::SeqCst)
        + local.range_read_calls.load(Ordering::SeqCst)
        + local.has_blob_calls.load(Ordering::SeqCst);
    assert_eq!(local_reads_after, local_reads_before);
    assert_eq!(peer.full_read_calls.load(Ordering::SeqCst), 0);
    assert_eq!(peer.range_read_calls.load(Ordering::SeqCst), 0);
    assert_eq!(peer.has_blob_calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn singleflight_leader_panic_increments_panics_total_and_wakes_waiters() {
    let read_started = Arc::new(tokio::sync::Notify::new());
    let (gate_tx, gate_rx) = watch::channel(false);

    let mut local = ScriptedBlobStore::new("gs://local");
    local.read_started = Some(Arc::clone(&read_started));
    local.read_gate = Some(gate_rx);
    local.panic_on_read.store(true, Ordering::SeqCst);
    let local = Arc::new(local);

    let blob_id = vec![0xd6; 20];
    let payload = Bytes::from_static(b"recovered after panic");
    local.put_blob(&blob_id, payload.clone()).await.unwrap();

    let metadata: Arc<dyn MetadataStore> = Arc::new(MemoryMetadataStore::new());
    let repl = Arc::new(ReplicatedBlobStore::new(
        local.clone(),
        vec![],
        metadata,
        ReplicatedBlobStoreConfig::default(),
    ));
    let metrics = crate::metrics::ServerMetrics::new();

    let leader = tokio::spawn({
        let repl = Arc::clone(&repl);
        let blob_id = blob_id.clone();
        let metrics = metrics.clone();
        async move {
            crate::resilience::with_rpc_context(None, Some(metrics), repl.get_blob(&blob_id)).await
        }
    });
    tokio::time::timeout(Duration::from_secs(2), read_started.notified())
        .await
        .expect("singleflight leader should start local read");

    let waiter = tokio::spawn({
        let repl = Arc::clone(&repl);
        let blob_id = blob_id.clone();
        let metrics = metrics.clone();
        async move {
            crate::resilience::with_rpc_context(None, Some(metrics), repl.get_blob(&blob_id)).await
        }
    });
    let deadline = Instant::now() + Duration::from_secs(2);
    while repl.stats().singleflight_coalesced.load(Ordering::Relaxed) < 1 {
        assert!(Instant::now() < deadline, "waiter should coalesce");
        tokio::time::sleep(Duration::from_millis(2)).await;
    }

    let _ = gate_tx.send(true);
    let (leader_res, waiter_res) = tokio::join!(leader, waiter);
    for (label, res) in [
        ("leader", leader_res.unwrap()),
        ("waiter", waiter_res.unwrap()),
    ] {
        let err = res.expect_err("panicked singleflight must return Backend error");
        assert!(
            matches!(err, StoreError::Backend(_)),
            "{label}: expected Backend, got {err:?}"
        );
        let status = tonic::Status::from(err);
        assert_eq!(status.code(), tonic::Code::Internal);
        assert!(!status.message().contains("secret singleflight fetch panic"));
    }

    assert_eq!(metrics.snapshot().panics_total, 1);
    assert!(repl.inner.inflight.lock().unwrap().is_empty());

    // Subsequent fetch after the panic succeeds normally.
    local.panic_on_read.store(false, Ordering::SeqCst);
    assert_eq!(repl.get_blob(&blob_id).await.unwrap(), Some(payload));
}

#[tokio::test]
async fn singleflight_tight_caller_deadline_returns_deadline_exceeded_without_cancelling_leader() {
    let read_started = Arc::new(tokio::sync::Notify::new());
    let (gate_tx, gate_rx) = watch::channel(false);

    let mut local = ScriptedBlobStore::new("gs://local");
    local.read_started = Some(Arc::clone(&read_started));
    local.read_gate = Some(gate_rx);
    let local = Arc::new(local);

    let blob_a = vec![0xd7; 20];
    let payload_a = Bytes::from_static(b"shared blob a");
    local.put_blob(&blob_a, payload_a.clone()).await.unwrap();

    let blob_b = vec![0xd8; 20];
    let payload_b = Bytes::from_static(b"shared blob b");
    local.put_blob(&blob_b, payload_b.clone()).await.unwrap();

    let metadata: Arc<dyn MetadataStore> = Arc::new(MemoryMetadataStore::new());
    let repl = Arc::new(ReplicatedBlobStore::new(
        local.clone(),
        vec![],
        metadata,
        ReplicatedBlobStoreConfig::default(),
    ));

    // Scenario A: coalesced waiter hits a tight RPC deadline without cancelling the shared fetch.
    let long_caller = tokio::spawn({
        let repl = Arc::clone(&repl);
        let blob_a = blob_a.clone();
        async move {
            crate::resilience::with_rpc_deadline(
                Some(std::time::Instant::now() + Duration::from_secs(5)),
                repl.get_blob(&blob_a),
            )
            .await
        }
    });
    tokio::time::timeout(Duration::from_secs(2), read_started.notified())
        .await
        .expect("leader should start fetch for blob_a");

    let tight_waiter_err = crate::resilience::with_rpc_deadline(
        Some(std::time::Instant::now() + Duration::from_millis(40)),
        repl.get_blob(&blob_a),
    )
    .await
    .unwrap_err();
    assert!(
        matches!(tight_waiter_err, StoreError::DeadlineExceeded(_)),
        "expected DeadlineExceeded for tight waiter, got {tight_waiter_err:?}"
    );
    assert_eq!(
        repl.stats().singleflight_coalesced.load(Ordering::Relaxed),
        1
    );

    let _ = gate_tx.send(true);
    assert_eq!(long_caller.await.unwrap().unwrap(), Some(payload_a));
    assert_eq!(local.full_read_calls.load(Ordering::SeqCst), 1);

    // Scenario B: leader initiator itself has a tight RPC deadline; detached fetch still
    // completes for the coalesced waiter with a longer deadline.
    let _ = gate_tx.send(false);
    let tight_leader = tokio::spawn({
        let repl = Arc::clone(&repl);
        let blob_b = blob_b.clone();
        async move {
            crate::resilience::with_rpc_deadline(
                Some(std::time::Instant::now() + Duration::from_millis(200)),
                repl.get_blob(&blob_b),
            )
            .await
        }
    });
    tokio::time::timeout(Duration::from_secs(2), read_started.notified())
        .await
        .expect("detached leader should start fetch for blob_b");

    let long_waiter = tokio::spawn({
        let repl = Arc::clone(&repl);
        let blob_b = blob_b.clone();
        async move {
            crate::resilience::with_rpc_deadline(
                Some(std::time::Instant::now() + Duration::from_secs(5)),
                repl.get_blob(&blob_b),
            )
            .await
        }
    });
    let deadline = Instant::now() + Duration::from_secs(2);
    while repl.stats().singleflight_coalesced.load(Ordering::Relaxed) < 2 {
        assert!(Instant::now() < deadline, "long waiter should coalesce");
        tokio::time::sleep(Duration::from_millis(2)).await;
    }

    let leader_err = tight_leader.await.unwrap().unwrap_err();
    assert!(
        matches!(leader_err, StoreError::DeadlineExceeded(_)),
        "expected DeadlineExceeded for tight leader caller, got {leader_err:?}"
    );

    let _ = gate_tx.send(true);
    assert_eq!(long_waiter.await.unwrap().unwrap(), Some(payload_b));
    assert_eq!(
        local.full_read_calls.load(Ordering::SeqCst),
        2,
        "detached singleflight must run exactly once per blob"
    );
}

#[tokio::test]
async fn single_replica_transient_retry_fails_fast_when_rpc_deadline_is_tight() {
    let local = Arc::new(ScriptedBlobStore::new("gs://local"));
    let peer = Arc::new(ScriptedBlobStore::new("gs://peer"));
    let metadata: Arc<dyn MetadataStore> = Arc::new(MemoryMetadataStore::new());
    metadata.register_project("proj", None).await.unwrap();

    let blob_id = vec![0xda; 20];
    let large_len = SMALL_BLOB_MAX_BYTES + 128;
    let record = BlobRecord {
        blob_id: blob_id.clone(),
        content_size: large_len,
        inline_content: None,
        primary_location: Some("gs://local".to_string()),
        replicated_locations: vec!["gs://local".to_string()],
    };
    metadata.put_blob_record("proj", &record).await.unwrap();
    *local.fail_reads_after.lock().unwrap() = Some(StoreError::Unavailable("local 503".into()));

    let repl = Arc::new(ReplicatedBlobStore::new(
        local.clone(),
        vec![peer.clone()],
        metadata,
        ReplicatedBlobStoreConfig::default(),
    ));

    let tight_budget = Duration::from_millis(35);
    assert!(tight_budget < SINGLE_REPLICA_TRANSIENT_RETRY_BACKOFF);
    let started = std::time::Instant::now();

    // 1. `fetch_uncached` (ranged read bypassing singleflight).
    local.reset_read_counts();
    let range_res = crate::resilience::with_rpc_deadline(
        Some(std::time::Instant::now() + tight_budget),
        repl.get_blob_range_with_record(&record, 0, Some(64)),
    )
    .await;
    assert!(
        matches!(range_res, Err(StoreError::DeadlineExceeded(_))),
        "fetch_uncached: expected DeadlineExceeded, got {range_res:?}"
    );
    assert_eq!(local.total_read_attempts(), 1);

    // 2. `verify_eof_with_record`.
    local.reset_read_counts();
    let eof_res = crate::resilience::with_rpc_deadline(
        Some(std::time::Instant::now() + tight_budget),
        repl.verify_eof_with_record(&record),
    )
    .await;
    assert!(
        matches!(eof_res, Err(StoreError::DeadlineExceeded(_))),
        "verify_eof_with_record: expected DeadlineExceeded, got {eof_res:?}"
    );
    assert_eq!(local.total_read_attempts(), 1);

    // 3. `get_blob_range_stream`.
    local.reset_read_counts();
    let stream_res = crate::resilience::with_rpc_deadline(
        Some(std::time::Instant::now() + tight_budget),
        Arc::clone(&repl).get_blob_range_stream(record.clone(), 0, Some(64)),
    )
    .await;
    assert!(
        matches!(stream_res, Err(StoreError::DeadlineExceeded(_))),
        "get_blob_range_stream: expected DeadlineExceeded, got {stream_res:?}"
    );
    assert_eq!(local.total_read_attempts(), 1);

    // 4. `has_blob`.
    local.reset_read_counts();
    let has_res = crate::resilience::with_rpc_deadline(
        Some(std::time::Instant::now() + tight_budget),
        repl.has_blob(&blob_id),
    )
    .await;
    assert!(
        matches!(has_res, Err(StoreError::DeadlineExceeded(_))),
        "has_blob: expected DeadlineExceeded, got {has_res:?}"
    );
    assert_eq!(local.total_read_attempts(), 1);

    assert!(
        started.elapsed() < SINGLE_REPLICA_TRANSIENT_RETRY_BACKOFF,
        "tight single-replica retries must fail fast without sleeping {:?}",
        SINGLE_REPLICA_TRANSIENT_RETRY_BACKOFF
    );
    assert_eq!(peer.total_read_attempts(), 0);
}

#[tokio::test]
async fn single_replica_peer_transient_retry_fails_fast_when_rpc_deadline_is_tight() {
    let local = Arc::new(ScriptedBlobStore::new("gs://local"));
    let peer = Arc::new(ScriptedBlobStore::new("gs://peer"));
    let metadata: Arc<dyn MetadataStore> = Arc::new(MemoryMetadataStore::new());
    metadata.register_project("proj", None).await.unwrap();

    let blob_id = vec![0xdb; 20];
    let large_len = SMALL_BLOB_MAX_BYTES + 128;
    let record = BlobRecord {
        blob_id: blob_id.clone(),
        content_size: large_len,
        inline_content: None,
        primary_location: Some("gs://peer".to_string()),
        replicated_locations: vec!["gs://peer".to_string()],
    };
    metadata.put_blob_record("proj", &record).await.unwrap();
    *peer.fail_reads_after.lock().unwrap() = Some(StoreError::Unavailable("peer 503".into()));

    let repl = Arc::new(ReplicatedBlobStore::new(
        local.clone(),
        vec![peer.clone()],
        metadata,
        ReplicatedBlobStoreConfig::default(),
    ));

    let tight_budget = Duration::from_millis(35);
    assert!(tight_budget < SINGLE_REPLICA_TRANSIENT_RETRY_BACKOFF);
    let started = std::time::Instant::now();

    // 1. `fetch_uncached` (ranged read bypassing singleflight, plus direct full-span fetch).
    local.reset_read_counts();
    peer.reset_read_counts();
    let range_res = crate::resilience::with_rpc_deadline(
        Some(std::time::Instant::now() + tight_budget),
        repl.get_blob_range_with_record(&record, 0, Some(64)),
    )
    .await;
    assert!(
        matches!(range_res, Err(StoreError::DeadlineExceeded(_))),
        "fetch_uncached(range): expected DeadlineExceeded, got {range_res:?}"
    );
    assert_eq!(local.total_read_attempts(), 1);
    assert_eq!(peer.total_read_attempts(), 1);

    local.reset_read_counts();
    peer.reset_read_counts();
    let full_res = crate::resilience::with_rpc_deadline(
        Some(std::time::Instant::now() + tight_budget),
        repl.inner
            .fetch_uncached(&blob_id, Some(&record), ReadSpan::Full),
    )
    .await;
    assert!(
        matches!(full_res, Err(StoreError::DeadlineExceeded(_))),
        "fetch_uncached(full): expected DeadlineExceeded, got {full_res:?}"
    );
    assert_eq!(local.total_read_attempts(), 1);
    assert_eq!(peer.total_read_attempts(), 1);

    // 2. `verify_eof_with_record`.
    local.reset_read_counts();
    peer.reset_read_counts();
    let eof_res = crate::resilience::with_rpc_deadline(
        Some(std::time::Instant::now() + tight_budget),
        repl.verify_eof_with_record(&record),
    )
    .await;
    assert!(
        matches!(eof_res, Err(StoreError::DeadlineExceeded(_))),
        "verify_eof_with_record: expected DeadlineExceeded, got {eof_res:?}"
    );
    assert_eq!(local.total_read_attempts(), 1);
    assert_eq!(peer.total_read_attempts(), 1);

    // 3. `get_blob_range_stream` (`open_peer_stream`).
    local.reset_read_counts();
    peer.reset_read_counts();
    let stream_res = crate::resilience::with_rpc_deadline(
        Some(std::time::Instant::now() + tight_budget),
        Arc::clone(&repl).get_blob_range_stream(record.clone(), 0, Some(64)),
    )
    .await;
    assert!(
        matches!(stream_res, Err(StoreError::DeadlineExceeded(_))),
        "get_blob_range_stream: expected DeadlineExceeded, got {stream_res:?}"
    );
    assert_eq!(local.total_read_attempts(), 1);
    assert_eq!(peer.total_read_attempts(), 1);

    // 4. `has_blob`.
    local.reset_read_counts();
    peer.reset_read_counts();
    let has_res = crate::resilience::with_rpc_deadline(
        Some(std::time::Instant::now() + tight_budget),
        repl.has_blob(&blob_id),
    )
    .await;
    assert!(
        matches!(has_res, Err(StoreError::DeadlineExceeded(_))),
        "has_blob: expected DeadlineExceeded, got {has_res:?}"
    );
    assert_eq!(local.total_read_attempts(), 1);
    assert_eq!(peer.total_read_attempts(), 1);

    assert!(
        started.elapsed() < SINGLE_REPLICA_TRANSIENT_RETRY_BACKOFF,
        "tight single-replica peer retries must fail fast without sleeping {:?}",
        SINGLE_REPLICA_TRANSIENT_RETRY_BACKOFF
    );
}
