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

//! Byte-bounded L1 memory LRU, singleflight coalescing, and scope authorization state.
//!
//! # Authority and Crash-Safety Ordering
//! `ByteBoundedLru` caps memory by payload, key overhead, and (in RAM-only / L2-disabled mode)
//! per-entry authorized scope records, skipping objects larger than `MAX_L1_OBJECT_BYTES` and
//! never serving shared CAS entries without a verified scope authorization. When L2 disk caching
//! is enabled (`l2_dir.is_some()` and `max_l2_object_bytes > 0`), scope authorizations live in
//! the fixed-cap `authorized` LRU plus on-disk markers; when L2 is disabled (`effective_cap == 0`),
//! scope authorizations are coupled to L1 entry lifetime and reclaimed on eviction.
//!
//! # Concurrency and Merge Invariants
//! The `l1`, `authorized`, and `inflight` mutexes are never nested or held across blocking
//! disk I/O. Concurrent cold misses coalesce via [`SingleflightGuard`] keyed by
//! `(scope_hex, kind, id)` over a `watch` channel; dropping an unpublished leader removes
//! the entry so surviving waiters elect a new leader.

use std::collections::HashMap;
use std::fs;
use std::io::Read as _;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use cc_common::MAX_GRPC_MESSAGE_BYTES;
use lru::LruCache;
use tokio::sync::watch;

use super::l2::{
    discard_invalid_l2_entry, ensure_private_dir_within, is_regular_file, is_valid_object_id,
    l2_payload_is_valid, maybe_refresh_l2_mtime, write_marker_private,
};
use super::{CacheInner, CacheScope, MAX_L1_OBJECT_BYTES, ObjectKind};

/// Fixed per-entry map/node overhead charged against the L1 byte budget.
pub(super) const L1_ENTRY_OVERHEAD_BYTES: usize = 64;

/// Fixed per-scope hash/node overhead charged against the L1 byte budget when a shared CAS entry
/// tracks authorized scopes directly in L1 (RAM-only / L2-disabled mode). Combined with a 64-byte
/// `scope_hex` digest this accounts 128 bytes per scope record.
pub(super) const L1_SCOPE_AUTH_OVERHEAD_BYTES: usize = 64;

/// Fixed entry cap for the in-memory `authorized` LRU in disk-backed mode (where L2 disk markers
/// backstop LRU eviction without upstream RPCs).
pub(super) const MAX_AUTHORIZED_CACHE_ENTRIES: usize = 65_536;

/// `(partition_hex, kind, id)`: the scope for scoped kinds (`Commit`, `View`, `Operation`),
/// the upstream otherwise (`Tree`, `File`, `Symlink`).
pub(super) type L1Key = (String, ObjectKind, Vec<u8>);

pub(super) fn l1_key_overhead(key: &L1Key) -> usize {
    key.0
        .len()
        .saturating_add(key.2.len())
        .saturating_add(L1_ENTRY_OVERHEAD_BYTES)
}

pub(super) fn l1_scope_auth_weight(scope_hex: &str) -> usize {
    scope_hex.len().saturating_add(L1_SCOPE_AUTH_OVERHEAD_BYTES)
}

#[cfg(test)]
pub(super) fn l1_entry_weight(key: &L1Key, val: &Bytes) -> usize {
    val.len().saturating_add(l1_key_overhead(key))
}

/// Authorized scopes attached to a shared CAS L1 entry in RAM-only / L2-disabled mode.
///
/// Optimized so disk-backed and scoped entries (`Empty`) and single-scope RAM-only entries
/// (`Single`) avoid allocating an inner `LruCache`, while multi-scope / rotating-token entries
/// promote to an LRU (`Many`) so oldest scopes evict cleanly under tight byte budgets.
enum L1AuthScopes {
    Empty,
    Single(String),
    Many(Box<LruCache<String, ()>>),
}

impl L1AuthScopes {
    fn contains_peek(&self, scope_hex: &str) -> bool {
        match self {
            Self::Empty => false,
            Self::Single(s) => s == scope_hex,
            Self::Many(lru) => lru.peek(scope_hex).is_some(),
        }
    }

    fn contains_and_touch(&mut self, scope_hex: &str) -> bool {
        match self {
            Self::Empty => false,
            Self::Single(s) => s == scope_hex,
            Self::Many(lru) => lru.get(scope_hex).is_some(),
        }
    }

    /// Inserts `scope_hex` at MRU and returns the net bytes added (`0` if already present).
    fn insert(&mut self, scope_hex: &str) -> usize {
        match self {
            Self::Empty => {
                let added = l1_scope_auth_weight(scope_hex);
                *self = Self::Single(scope_hex.to_string());
                added
            }
            Self::Single(existing) => {
                if existing == scope_hex {
                    return 0;
                }
                let prev = std::mem::take(existing);
                let added = l1_scope_auth_weight(scope_hex);
                let mut lru = LruCache::unbounded();
                lru.put(prev, ());
                lru.put(scope_hex.to_string(), ());
                *self = Self::Many(Box::new(lru));
                added
            }
            Self::Many(lru) => {
                if lru.get(scope_hex).is_some() {
                    return 0;
                }
                let added = l1_scope_auth_weight(scope_hex);
                lru.put(scope_hex.to_string(), ());
                added
            }
        }
    }

    /// Evicts the least-recently-used scope other than `keep_scope_hex`, returning the reclaimed
    /// bytes (`0` if no evictable scope remains).
    fn pop_lru_except(&mut self, keep_scope_hex: &str) -> usize {
        match self {
            Self::Empty => 0,
            Self::Single(existing) => {
                if existing == keep_scope_hex {
                    0
                } else {
                    let reclaimed = l1_scope_auth_weight(existing);
                    *self = Self::Empty;
                    reclaimed
                }
            }
            Self::Many(lru) => {
                if lru
                    .peek_lru()
                    .is_some_and(|(k, _)| k.as_str() == keep_scope_hex)
                {
                    if lru.len() <= 1 {
                        return 0;
                    }
                    let _ = lru.get(keep_scope_hex);
                }
                let Some((evicted, ())) = lru.pop_lru() else {
                    *self = Self::Empty;
                    return 0;
                };
                let reclaimed = l1_scope_auth_weight(&evicted);
                if lru.is_empty() {
                    *self = Self::Empty;
                } else if lru.len() == 1
                    && let Some((only, ())) = lru.pop_lru()
                {
                    *self = Self::Single(only);
                }
                reclaimed
            }
        }
    }

    /// Evicts the least-recently-used scope (if any), returning reclaimed bytes.
    fn pop_lru_any(&mut self) -> usize {
        match self {
            Self::Empty => 0,
            Self::Single(existing) => {
                let reclaimed = l1_scope_auth_weight(existing);
                *self = Self::Empty;
                reclaimed
            }
            Self::Many(lru) => {
                let Some((evicted, ())) = lru.pop_lru() else {
                    *self = Self::Empty;
                    return 0;
                };
                let reclaimed = l1_scope_auth_weight(&evicted);
                if lru.is_empty() {
                    *self = Self::Empty;
                } else if lru.len() == 1
                    && let Some((only, ())) = lru.pop_lru()
                {
                    *self = Self::Single(only);
                }
                reclaimed
            }
        }
    }

    #[cfg(test)]
    fn recomputed_bytes(&self) -> usize {
        match self {
            Self::Empty => 0,
            Self::Single(s) => l1_scope_auth_weight(s),
            Self::Many(lru) => lru
                .iter()
                .map(|(s, _)| l1_scope_auth_weight(s))
                .fold(0usize, usize::saturating_add),
        }
    }

    #[cfg(test)]
    fn len(&self) -> usize {
        match self {
            Self::Empty => 0,
            Self::Single(_) => 1,
            Self::Many(lru) => lru.len(),
        }
    }
}

pub(super) struct L1Entry {
    pub(super) val: Bytes,
    authorized_scopes: L1AuthScopes,
    scopes_bytes: usize,
}

impl L1Entry {
    fn weight(&self, key_overhead: usize) -> usize {
        self.val
            .len()
            .saturating_add(key_overhead)
            .saturating_add(self.scopes_bytes)
    }
}

pub(super) struct ByteBoundedLru {
    pub(super) map: LruCache<L1Key, L1Entry>,
    pub(super) current_bytes: usize,
    pub(super) max_bytes: usize,
    shared_counts: HashMap<ObjectKind, HashMap<Vec<u8>, usize>>,
}

impl ByteBoundedLru {
    pub(super) fn new(max_bytes: usize) -> Self {
        Self {
            map: LruCache::unbounded(),
            current_bytes: 0,
            max_bytes,
            shared_counts: HashMap::new(),
        }
    }

    fn inc_shared(&mut self, key: &L1Key) {
        if !key.1.is_scoped() {
            *self
                .shared_counts
                .entry(key.1)
                .or_default()
                .entry(key.2.clone())
                .or_insert(0) += 1;
        }
    }

    fn dec_shared(&mut self, key: &L1Key) {
        if !key.1.is_scoped()
            && let Some(by_id) = self.shared_counts.get_mut(&key.1)
            && let Some(count) = by_id.get_mut(key.2.as_slice())
        {
            if *count <= 1 {
                by_id.remove(key.2.as_slice());
            } else {
                *count -= 1;
            }
        }
    }

    pub(super) fn contains_shared(&self, kind: ObjectKind, id_bytes: &[u8]) -> bool {
        self.shared_counts
            .get(&kind)
            .is_some_and(|by_id| by_id.contains_key(id_bytes))
    }

    pub(super) fn snapshot_keys(&self) -> Vec<L1Key> {
        self.map.iter().map(|(k, _)| k.clone()).collect()
    }

    pub(super) fn get(&mut self, key: &L1Key) -> Option<Bytes> {
        self.map.get(key).map(|entry| entry.val.clone())
    }

    pub(super) fn get_authorized(
        &mut self,
        key: &L1Key,
        auth_scope: Option<&str>,
    ) -> Option<Bytes> {
        let entry = match auth_scope {
            None => self.map.get(key)?,
            Some(scope_hex) => {
                // Peek first so unauthorized callers cannot promote another scope's L1 entry.
                if !self
                    .map
                    .peek(key)
                    .is_some_and(|entry| entry.authorized_scopes.contains_peek(scope_hex))
                {
                    return None;
                }
                let entry = self.map.get_mut(key)?;
                let _ = entry.authorized_scopes.contains_and_touch(scope_hex);
                entry
            }
        };
        Some(entry.val.clone())
    }

    pub(super) fn is_scope_authorized(&self, key: &L1Key, scope_hex: &str) -> bool {
        self.map
            .peek(key)
            .is_some_and(|entry| entry.authorized_scopes.contains_peek(scope_hex))
    }

    pub(super) fn peek_len(&self, key: &L1Key) -> Option<u64> {
        self.map.peek(key).map(|entry| entry.val.len() as u64)
    }

    pub(super) fn peek_authorized_len(&self, key: &L1Key, scope_hex: &str) -> Option<u64> {
        let entry = self.map.peek(key)?;
        entry
            .authorized_scopes
            .contains_peek(scope_hex)
            .then_some(entry.val.len() as u64)
    }

    pub(super) fn remove(&mut self, key: &L1Key) {
        if let Some(prev) = self.map.pop(key) {
            let prev_weight = prev.weight(l1_key_overhead(key));
            self.current_bytes = self.current_bytes.saturating_sub(prev_weight);
            self.dec_shared(key);
        }
    }

    fn evict_to_budget(&mut self, keep_key: &L1Key, keep_scope: Option<&str>) {
        while self.current_bytes > self.max_bytes && self.map.len() > 1 {
            // `keep_key` was just accessed/inserted at MRU; double-check defensively so eviction
            // never drops the newly inserted or newly authorized entry while older entries exist.
            if self.map.peek_lru().is_some_and(|(k, _)| k == keep_key) {
                let _ = self.map.get(keep_key);
            }
            let Some((evicted_key, evicted_entry)) = self.map.pop_lru() else {
                self.current_bytes = 0;
                self.shared_counts.clear();
                return;
            };
            let evicted_weight = evicted_entry.weight(l1_key_overhead(&evicted_key));
            self.current_bytes = self.current_bytes.saturating_sub(evicted_weight);
            self.dec_shared(&evicted_key);
        }
        if self.current_bytes > self.max_bytes
            && let Some(entry) = self.map.get_mut(keep_key)
        {
            while self.current_bytes > self.max_bytes {
                let reclaimed = match keep_scope {
                    Some(scope_hex) => entry.authorized_scopes.pop_lru_except(scope_hex),
                    None => entry.authorized_scopes.pop_lru_any(),
                };
                if reclaimed == 0 {
                    break;
                }
                entry.scopes_bytes = entry.scopes_bytes.saturating_sub(reclaimed);
                self.current_bytes = self.current_bytes.saturating_sub(reclaimed);
            }
        }
    }

    pub(super) fn put(&mut self, key: L1Key, val: Bytes) -> bool {
        self.put_with_scope(key, val, None)
    }

    pub(super) fn put_with_scope(
        &mut self,
        key: L1Key,
        val: Bytes,
        auth_scope: Option<&str>,
    ) -> bool {
        let key_overhead = l1_key_overhead(&key);
        let min_scope_weight = auth_scope.map_or(0, l1_scope_auth_weight);
        let min_weight = val
            .len()
            .saturating_add(key_overhead)
            .saturating_add(min_scope_weight);
        if self.max_bytes == 0 || val.len() > MAX_L1_OBJECT_BYTES || min_weight > self.max_bytes {
            self.remove(&key);
            return false;
        }
        if let Some(entry) = self.map.get_mut(&key) {
            let prev_val_len = entry.val.len();
            let new_val_len = val.len();
            entry.val = val;
            self.current_bytes = self
                .current_bytes
                .saturating_sub(prev_val_len)
                .saturating_add(new_val_len);
            if let Some(scope_hex) = auth_scope {
                let added = entry.authorized_scopes.insert(scope_hex);
                entry.scopes_bytes = entry.scopes_bytes.saturating_add(added);
                self.current_bytes = self.current_bytes.saturating_add(added);
            }
        } else {
            self.inc_shared(&key);
            let mut entry = L1Entry {
                val,
                authorized_scopes: L1AuthScopes::Empty,
                scopes_bytes: 0,
            };
            if let Some(scope_hex) = auth_scope {
                entry.scopes_bytes = entry.authorized_scopes.insert(scope_hex);
            }
            let entry_weight = entry.weight(key_overhead);
            self.map.put(key.clone(), entry);
            self.current_bytes = self.current_bytes.saturating_add(entry_weight);
        }
        self.evict_to_budget(&key, auth_scope);
        true
    }

    pub(super) fn authorize_existing(&mut self, key: &L1Key, scope_hex: &str) -> bool {
        let key_overhead = l1_key_overhead(key);
        let scope_weight = l1_scope_auth_weight(scope_hex);
        let Some(entry) = self.map.peek(key) else {
            return false;
        };
        if !entry.authorized_scopes.contains_peek(scope_hex) {
            let min_weight = entry
                .val
                .len()
                .saturating_add(key_overhead)
                .saturating_add(scope_weight);
            if self.max_bytes == 0 || min_weight > self.max_bytes {
                return false;
            }
        }
        let Some(entry) = self.map.get_mut(key) else {
            return false;
        };
        let added = entry.authorized_scopes.insert(scope_hex);
        if added > 0 {
            entry.scopes_bytes = entry.scopes_bytes.saturating_add(added);
            self.current_bytes = self.current_bytes.saturating_add(added);
            self.evict_to_budget(key, Some(scope_hex));
        }
        true
    }

    #[cfg(test)]
    pub(super) fn debug_recomputed_bytes(&self) -> usize {
        self.map
            .iter()
            .map(|(k, entry)| {
                debug_assert_eq!(
                    entry.scopes_bytes,
                    entry.authorized_scopes.recomputed_bytes()
                );
                entry.weight(l1_key_overhead(k))
            })
            .fold(0usize, usize::saturating_add)
    }

    #[cfg(test)]
    pub(super) fn scope_auth_count(&self, key: &L1Key) -> usize {
        self.map
            .peek(key)
            .map_or(0, |entry| entry.authorized_scopes.len())
    }
}

pub(super) type InflightKey = (String, ObjectKind, Vec<u8>);

#[derive(Clone)]
pub(super) enum FlightOutcome {
    Ok(Bytes),
    Err(Arc<tonic::Status>),
}

/// Clones a [`tonic::Status`] preserving code, message, binary details, and trailing metadata.
pub(crate) fn clone_status(status: &tonic::Status) -> tonic::Status {
    tonic::Status::with_details_and_metadata(
        status.code(),
        status.message(),
        Bytes::copy_from_slice(status.details()),
        status.metadata().clone(),
    )
}

/// The leader publishes its fetched bytes or upstream error through the `watch` channel. A `watch`
/// keeps the last value, so a waiter that joined just before the leader finished still observes
/// the outcome. If the leader is cancelled/dropped before publishing, the channel closes with
/// `None` so surviving waiters can elect a new leader.
pub(super) type InflightMap = Mutex<HashMap<InflightKey, watch::Receiver<Option<FlightOutcome>>>>;

pub(super) struct SingleflightGuard<'a> {
    pub(super) inflight: &'a InflightMap,
    pub(super) key: InflightKey,
    pub(super) result: watch::Sender<Option<FlightOutcome>>,
}

impl SingleflightGuard<'_> {
    pub(super) fn publish(&self, fetched: &Bytes) {
        self.result
            .send_replace(Some(FlightOutcome::Ok(fetched.clone())));
    }

    pub(super) fn publish_err(&self, err: &tonic::Status) {
        self.result
            .send_replace(Some(FlightOutcome::Err(Arc::new(clone_status(err)))));
    }
}

impl Drop for SingleflightGuard<'_> {
    fn drop(&mut self) {
        // The sender drops after this, which closes the channel. Waiters that joined before
        // then see either the published outcome or, if the leader was cancelled before
        // publishing, a closed channel, and retry.
        self.inflight
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&self.key);
    }
}

pub(super) enum Flight<'a> {
    Leader(SingleflightGuard<'a>),
    Waiter(watch::Receiver<Option<FlightOutcome>>),
}

pub(super) type AuthKey = (String, ObjectKind, Vec<u8>);

impl CacheInner {
    pub(super) fn l1_key(scope: &CacheScope, kind: ObjectKind, id_bytes: &[u8]) -> L1Key {
        if kind.is_scoped() {
            (scope.scope_hex.clone(), kind, id_bytes.to_vec())
        } else {
            (scope.upstream_hex.clone(), kind, id_bytes.to_vec())
        }
    }

    pub(super) fn authorize_scope(&self, scope: &CacheScope, kind: ObjectKind, id_bytes: &[u8]) {
        self.authorize_scope_inner(scope, kind, id_bytes, true);
    }

    pub(super) fn authorize_scope_inner(
        &self,
        scope: &CacheScope,
        kind: ObjectKind,
        id_bytes: &[u8],
        persist_marker: bool,
    ) {
        if !is_valid_object_id(id_bytes) || kind.is_scoped() {
            return;
        }
        if self.uses_l1_coupled_auth() {
            self.l1
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .authorize_existing(&Self::l1_key(scope, kind, id_bytes), &scope.scope_hex);
            return;
        }
        let key = (scope.scope_hex.clone(), kind, id_bytes.to_vec());
        let want_disk_marker =
            persist_marker && self.effective_l2_object_cap() > 0 && self.l2_dir.is_some();
        let already_persisted = {
            let mut auth = self.authorized.lock().unwrap_or_else(|e| e.into_inner());
            let prev = auth.get(&key).copied();
            if prev.is_none() {
                auth.put(key.clone(), false);
            }
            prev.unwrap_or(false)
        };
        if !want_disk_marker || already_persisted {
            return;
        }
        if let Some(l2_dir) = self.l2_dir.as_deref()
            && let Some(marker) = self.scoped_path(&scope.scope_hex, kind, id_bytes)
        {
            let persisted = if is_regular_file(&marker) {
                true
            } else if let Some(parent) = marker.parent()
                && ensure_private_dir_within(l2_dir, parent).is_ok()
            {
                write_marker_private(&marker).is_ok()
            } else {
                false
            };
            if persisted {
                self.authorized
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .put(key, true);
            }
        }
    }

    pub(super) fn is_authorized_in_memory(
        &self,
        scope: &CacheScope,
        kind: ObjectKind,
        id_bytes: &[u8],
    ) -> bool {
        if !is_valid_object_id(id_bytes) {
            return false;
        }
        if kind.is_scoped() {
            return true;
        }
        if self.uses_l1_coupled_auth() {
            return self
                .l1
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .is_scope_authorized(&Self::l1_key(scope, kind, id_bytes), &scope.scope_hex);
        }
        let key = (scope.scope_hex.clone(), kind, id_bytes.to_vec());
        self.authorized
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&key)
            .is_some()
    }

    pub(super) fn is_authorized(
        &self,
        scope: &CacheScope,
        kind: ObjectKind,
        id_bytes: &[u8],
    ) -> bool {
        if !is_valid_object_id(id_bytes) {
            return false;
        }
        if kind.is_scoped() {
            return true;
        }
        if self.uses_l1_coupled_auth() {
            return self
                .l1
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .is_scope_authorized(&Self::l1_key(scope, kind, id_bytes), &scope.scope_hex);
        }
        let key = (scope.scope_hex.clone(), kind, id_bytes.to_vec());
        if self
            .authorized
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&key)
            .is_some()
        {
            return true;
        }
        let Some(marker) = self.scoped_path(&scope.scope_hex, kind, id_bytes) else {
            return false;
        };
        let _scope_guard = self.scope_io_lock.read().unwrap_or_else(|e| e.into_inner());
        if is_regular_file(&marker) {
            self.authorized
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .put(key, true);
            return true;
        }
        false
    }

    pub(super) fn put_write_through_inner(
        &self,
        scope: &CacheScope,
        kind: ObjectKind,
        id_bytes: &[u8],
        payload: &Bytes,
    ) -> bool {
        if !is_valid_object_id(id_bytes) {
            return false;
        }
        let inserted = self.insert_verified(scope, kind, id_bytes, payload);
        if inserted {
            self.write_through_objects.fetch_add(1, Ordering::Relaxed);
        }
        inserted
    }

    /// Validates `payload`, persists to L2 and/or L1, and authorizes `scope` only if at least
    /// one cache tier retained the object. Returns `false` if validation fails or neither tier
    /// stored the payload.
    pub(super) fn insert_verified(
        &self,
        scope: &CacheScope,
        kind: ObjectKind,
        id_bytes: &[u8],
        payload: &Bytes,
    ) -> bool {
        if !is_valid_object_id(id_bytes) {
            return false;
        }
        if !l2_payload_is_valid(kind, id_bytes, payload) {
            tracing::warn!("not caching invalid {kind:?} {}", hex::encode(id_bytes));
            return false;
        }
        let _scope_guard = self.scope_io_lock.read().unwrap_or_else(|e| e.into_inner());
        if self.uses_l1_coupled_auth() {
            let auth_scope = (!kind.is_scoped()).then_some(scope.scope_hex.as_str());
            return self
                .l1
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .put_with_scope(
                    Self::l1_key(scope, kind, id_bytes),
                    payload.clone(),
                    auth_scope,
                );
        }
        let max_l2 = self.effective_l2_object_cap();
        let l2_present = if max_l2 > 0
            && (payload.len() as u64) <= max_l2
            && let Some(dst) = self.object_path(scope, kind, id_bytes)
        {
            match self.write_l2_atomic(&dst, id_bytes, payload) {
                Ok(net_bytes_added) => {
                    self.record_l2_bytes_written(net_bytes_added);
                    true
                }
                Err(err) => {
                    self.l2_write_errors.fetch_add(1, Ordering::Relaxed);
                    tracing::warn!("failed to write L2 cache entry {}: {err}", dst.display());
                    false
                }
            }
        } else {
            false
        };
        let l1_inserted = self
            .l1
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .put(Self::l1_key(scope, kind, id_bytes), payload.clone());
        if !l2_present && !l1_inserted {
            return false;
        }
        self.authorize_scope_inner(scope, kind, id_bytes, l2_present);
        true
    }

    pub(super) fn lookup_l1_if_authorized_in_memory(
        &self,
        scope: &CacheScope,
        kind: ObjectKind,
        id_bytes: &[u8],
    ) -> Option<Bytes> {
        if !is_valid_object_id(id_bytes) {
            return None;
        }
        if self.uses_l1_coupled_auth() {
            let key = Self::l1_key(scope, kind, id_bytes);
            let auth_scope = (!kind.is_scoped()).then_some(scope.scope_hex.as_str());
            let hit = self
                .l1
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .get_authorized(&key, auth_scope)?;
            self.l1_hits.fetch_add(1, Ordering::Relaxed);
            return Some(hit);
        }
        if !self.is_authorized_in_memory(scope, kind, id_bytes) {
            return None;
        }
        let key = Self::l1_key(scope, kind, id_bytes);
        let hit = self
            .l1
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&key)?;
        self.l1_hits.fetch_add(1, Ordering::Relaxed);
        Some(hit)
    }

    pub(super) fn lookup_cached(
        &self,
        scope: &CacheScope,
        kind: ObjectKind,
        id_bytes: &[u8],
    ) -> Option<Bytes> {
        if self.uses_l1_coupled_auth() {
            return self.lookup_l1_if_authorized_in_memory(scope, kind, id_bytes);
        }
        if !is_valid_object_id(id_bytes) || !self.is_authorized(scope, kind, id_bytes) {
            return None;
        }
        let key = Self::l1_key(scope, kind, id_bytes);
        if let Some(hit) = self.l1.lock().unwrap_or_else(|e| e.into_inner()).get(&key) {
            self.l1_hits.fetch_add(1, Ordering::Relaxed);
            return Some(hit);
        }
        let path = self.object_path(scope, kind, id_bytes)?;
        let Ok(mut file) = fs::File::open(&path) else {
            return None;
        };
        let Ok(meta) = file.metadata() else {
            return None;
        };
        if !meta.is_file() {
            return None;
        }
        // Large `File` blobs (> `MAX_L1_OBJECT_BYTES`) must never be loaded into RAM; callers
        // stream them directly from L2 disk CAS via `read_cached_file_range`. Non-file unary
        // messages are still bounded by `MAX_GRPC_MESSAGE_BYTES`.
        let max_in_memory_len = if kind == ObjectKind::File {
            MAX_L1_OBJECT_BYTES as u64
        } else {
            MAX_GRPC_MESSAGE_BYTES as u64
        };
        let total_len = meta.len();
        if total_len > max_in_memory_len {
            return None;
        }
        let mut bytes = Vec::with_capacity(total_len as usize);
        if (&mut file)
            .take(max_in_memory_len.saturating_add(1))
            .read_to_end(&mut bytes)
            .is_err()
        {
            return None;
        }
        if (bytes.len() as u64) > max_in_memory_len {
            return None;
        }
        if !l2_payload_is_valid(kind, id_bytes, &bytes) {
            discard_invalid_l2_entry(&path);
            return None;
        }
        maybe_refresh_l2_mtime(&file, &path, &meta);
        self.l2_hits.fetch_add(1, Ordering::Relaxed);
        let b = Bytes::from(bytes);
        let _scope_guard = self.scope_io_lock.read().unwrap_or_else(|e| e.into_inner());
        if self.is_authorized_in_memory(scope, kind, id_bytes) {
            self.l1
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .put(key, b.clone());
        }
        Some(b)
    }
}
