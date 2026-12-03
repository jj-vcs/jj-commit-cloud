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
//! per-entry authorized scope records, skipping objects larger than `MAX_L1_OBJECT_BYTES`,
//! partitioning scoped kinds by `(namespace_hex, scope_hex)` and shared CAS kinds by
//! `upstream_hex`, and never serving shared entries without scope authorization. When L2 disk
//! caching is enabled (`l2_dir.is_some()` and `max_l2_object_bytes > 0`), scope authorizations
//! live in the fixed-cap `authorized` LRU plus on-disk markers persisted only when L2 stored the
//! object; when L2 is disabled (`effective_cap == 0`), authorizations couple to L1 entries and
//! are reclaimed on LRU eviction or namespace purge. `insert_verified_with_epoch` skips writes
//! when `purge_epoch` advances or a namespace purge is pending.
//!
//! # Concurrency and Merge Invariants
//! Locks follow `scope_io_lock -> l1 -> authorized -> pending_purges` (`inflight` is never
//! nested with them, and none of the mutexes are held across blocking disk I/O). `scope_io_lock`
//! is non-re-entrant: `*_locked` helpers rely on the caller's `&RwLockReadGuard<'_, ()>` without
//! re-acquiring it. Concurrent cold misses coalesce via [`SingleflightGuard`] keyed by
//! `(purge_epoch, scope_hex, kind, id)` over a `watch` channel; publishing removes the map entry
//! first so waiters retrying after a foreign-credential `UNAUTHENTICATED` or cancelled leader
//! never re-join a finished flight.

use std::collections::HashMap;
use std::fs;
use std::io::Read as _;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use jj_server_common::MAX_GRPC_MESSAGE_BYTES;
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

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(super) enum L1Partition {
    Shared {
        upstream_hex: String,
    },
    Scoped {
        namespace_hex: String,
        scope_hex: String,
    },
}

impl L1Partition {
    fn key_bytes(&self) -> usize {
        match self {
            Self::Shared { upstream_hex } => upstream_hex.len(),
            Self::Scoped {
                namespace_hex,
                scope_hex,
            } => namespace_hex.len().saturating_add(scope_hex.len()),
        }
    }
}

/// `(partition, kind, id)`: scoped by `(namespace_hex, scope_hex)` for scoped kinds
/// (`Commit`, `View`, `Operation`), or by `upstream_hex` otherwise (`Tree`, `File`, `Symlink`).
pub(super) type L1Key = (L1Partition, ObjectKind, Vec<u8>);

pub(super) fn l1_key_overhead(key: &L1Key) -> usize {
    key.0
        .key_bytes()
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

/// Refcounted intern table mapping `namespace_hex` to compact `u64` IDs for RAM-only /
/// L2-disabled per-entry scope authorizations.
///
/// Storing only an 8-byte namespace ID per scope record avoids duplicating 64-byte `namespace_hex`
/// strings across tens of thousands of L1 entries while letting `evict_namespace` strip every
/// credential variant belonging to a purged namespace. Entries are freed as soon as their last
/// L1 scope record is evicted or purged, bounding memory by live L1 entries.
#[derive(Default)]
struct NamespaceInterner {
    to_id: HashMap<String, u64>,
    by_id: HashMap<u64, (String, usize)>,
    next_id: u64,
}

impl NamespaceInterner {
    fn intern_or_inc(&mut self, namespace_hex: &str) -> u64 {
        if let Some(&id) = self.to_id.get(namespace_hex) {
            if let Some((_, count)) = self.by_id.get_mut(&id) {
                *count += 1;
            }
            return id;
        }
        let id = self.next_id;
        self.next_id = self.next_id.wrapping_add(1);
        self.to_id.insert(namespace_hex.to_string(), id);
        self.by_id.insert(id, (namespace_hex.to_string(), 1));
        id
    }

    fn lookup_id(&self, namespace_hex: &str) -> Option<u64> {
        self.to_id.get(namespace_hex).copied()
    }

    fn dec(&mut self, id: u64) {
        self.dec_by(id, 1);
    }

    fn dec_by(&mut self, id: u64, amount: usize) {
        if amount == 0 {
            return;
        }
        let remove_key = match self.by_id.get_mut(&id) {
            Some((ns_hex, count)) => {
                if *count <= amount {
                    Some(ns_hex.clone())
                } else {
                    *count -= amount;
                    None
                }
            }
            None => None,
        };
        if let Some(ns_hex) = remove_key {
            self.by_id.remove(&id);
            self.to_id.remove(&ns_hex);
        }
    }

    fn clear(&mut self) {
        self.to_id.clear();
        self.by_id.clear();
    }

    #[cfg(test)]
    fn debug_assert_matches(&self, expected: &HashMap<u64, usize>) {
        assert_eq!(self.to_id.len(), self.by_id.len());
        assert_eq!(self.by_id.len(), expected.len());
        for (&id, (ns_hex, count)) in &self.by_id {
            assert_eq!(self.to_id.get(ns_hex), Some(&id));
            assert_eq!(expected.get(&id), Some(count));
        }
    }
}

/// Authorized scopes attached to a shared CAS L1 entry in RAM-only / L2-disabled mode.
///
/// Optimized so disk-backed and scoped entries (`Empty`) and single-scope RAM-only entries
/// (`Single`) avoid allocating an inner `LruCache`, while multi-scope / rotating-token entries
/// promote to an LRU (`Many`) so oldest scopes evict cleanly under tight byte budgets. Each scope
/// carries its interned `ns_id` so namespace purging can revoke all credential variants of a
/// deleted repository without dropping other namespaces' authorizations.
enum L1AuthScopes {
    Empty,
    Single { scope_hex: String, ns_id: u64 },
    Many(Box<LruCache<String, u64>>),
}

impl L1AuthScopes {
    fn is_empty(&self) -> bool {
        matches!(self, Self::Empty)
    }

    fn contains_peek(&self, scope_hex: &str) -> bool {
        match self {
            Self::Empty => false,
            Self::Single { scope_hex: s, .. } => s == scope_hex,
            Self::Many(lru) => lru.peek(scope_hex).is_some(),
        }
    }

    fn contains_and_touch(&mut self, scope_hex: &str) -> bool {
        match self {
            Self::Empty => false,
            Self::Single { scope_hex: s, .. } => s == scope_hex,
            Self::Many(lru) => lru.get(scope_hex).is_some(),
        }
    }

    /// Inserts a scope not yet present at MRU and returns the net bytes added.
    fn insert_new(&mut self, scope_hex: &str, ns_id: u64) -> usize {
        debug_assert!(!self.contains_peek(scope_hex));
        let added = l1_scope_auth_weight(scope_hex);
        match self {
            Self::Empty => {
                *self = Self::Single {
                    scope_hex: scope_hex.to_string(),
                    ns_id,
                };
            }
            Self::Single {
                scope_hex: existing,
                ns_id: existing_ns,
            } => {
                let prev_scope = std::mem::take(existing);
                let prev_ns = *existing_ns;
                let mut lru = LruCache::unbounded();
                lru.put(prev_scope, prev_ns);
                lru.put(scope_hex.to_string(), ns_id);
                *self = Self::Many(Box::new(lru));
            }
            Self::Many(lru) => {
                lru.put(scope_hex.to_string(), ns_id);
            }
        }
        added
    }

    /// Evicts the least-recently-used scope other than `keep_scope_hex`, returning
    /// `(reclaimed_bytes, evicted_ns_id)` (`None` if no evictable scope remains).
    fn pop_lru_except(&mut self, keep_scope_hex: &str) -> Option<(usize, u64)> {
        match self {
            Self::Empty => None,
            Self::Single { scope_hex, ns_id } => {
                if scope_hex == keep_scope_hex {
                    None
                } else {
                    let reclaimed = l1_scope_auth_weight(scope_hex);
                    let evicted_ns = *ns_id;
                    *self = Self::Empty;
                    Some((reclaimed, evicted_ns))
                }
            }
            Self::Many(lru) => {
                if lru
                    .peek_lru()
                    .is_some_and(|(k, _)| k.as_str() == keep_scope_hex)
                {
                    if lru.len() <= 1 {
                        return None;
                    }
                    let _ = lru.get(keep_scope_hex);
                }
                let Some((evicted_scope, evicted_ns)) = lru.pop_lru() else {
                    *self = Self::Empty;
                    return None;
                };
                let reclaimed = l1_scope_auth_weight(&evicted_scope);
                if lru.is_empty() {
                    *self = Self::Empty;
                } else if lru.len() == 1
                    && let Some((only_scope, only_ns)) = lru.pop_lru()
                {
                    *self = Self::Single {
                        scope_hex: only_scope,
                        ns_id: only_ns,
                    };
                }
                Some((reclaimed, evicted_ns))
            }
        }
    }

    /// Evicts the least-recently-used scope (if any), returning `(reclaimed_bytes, evicted_ns_id)`.
    fn pop_lru_any(&mut self) -> Option<(usize, u64)> {
        match self {
            Self::Empty => None,
            Self::Single { scope_hex, ns_id } => {
                let reclaimed = l1_scope_auth_weight(scope_hex);
                let evicted_ns = *ns_id;
                *self = Self::Empty;
                Some((reclaimed, evicted_ns))
            }
            Self::Many(lru) => {
                let Some((evicted_scope, evicted_ns)) = lru.pop_lru() else {
                    *self = Self::Empty;
                    return None;
                };
                let reclaimed = l1_scope_auth_weight(&evicted_scope);
                if lru.is_empty() {
                    *self = Self::Empty;
                } else if lru.len() == 1
                    && let Some((only_scope, only_ns)) = lru.pop_lru()
                {
                    *self = Self::Single {
                        scope_hex: only_scope,
                        ns_id: only_ns,
                    };
                }
                Some((reclaimed, evicted_ns))
            }
        }
    }

    fn for_each_ns_id(&self, mut f: impl FnMut(u64)) {
        match self {
            Self::Empty => {}
            Self::Single { ns_id, .. } => f(*ns_id),
            Self::Many(lru) => {
                for (_, &ns_id) in lru.iter() {
                    f(ns_id);
                }
            }
        }
    }

    /// Strips all scopes belonging to `target_ns_id`, returning `(reclaimed_bytes, removed_count)`.
    fn remove_namespace(&mut self, target_ns_id: u64) -> (usize, usize) {
        match self {
            Self::Empty => (0, 0),
            Self::Single { scope_hex, ns_id } => {
                if *ns_id == target_ns_id {
                    let reclaimed = l1_scope_auth_weight(scope_hex);
                    *self = Self::Empty;
                    (reclaimed, 1)
                } else {
                    (0, 0)
                }
            }
            Self::Many(lru) => {
                let mut doomed = Vec::new();
                for (scope_hex, &ns_id) in lru.iter() {
                    if ns_id == target_ns_id {
                        doomed.push(scope_hex.clone());
                    }
                }
                if doomed.is_empty() {
                    return (0, 0);
                }
                let mut reclaimed = 0usize;
                let mut removed = 0usize;
                for scope_hex in doomed {
                    if lru.pop(&scope_hex).is_some() {
                        reclaimed = reclaimed.saturating_add(l1_scope_auth_weight(&scope_hex));
                        removed = removed.saturating_add(1);
                    }
                }
                if lru.is_empty() {
                    *self = Self::Empty;
                } else if lru.len() == 1
                    && let Some((only_scope, only_ns)) = lru.pop_lru()
                {
                    *self = Self::Single {
                        scope_hex: only_scope,
                        ns_id: only_ns,
                    };
                }
                (reclaimed, removed)
            }
        }
    }

    #[cfg(test)]
    fn recomputed_bytes(&self) -> usize {
        match self {
            Self::Empty => 0,
            Self::Single { scope_hex, .. } => l1_scope_auth_weight(scope_hex),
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
            Self::Single { .. } => 1,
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
    namespaces: NamespaceInterner,
}

impl ByteBoundedLru {
    pub(super) fn new(max_bytes: usize) -> Self {
        Self {
            map: LruCache::unbounded(),
            current_bytes: 0,
            max_bytes,
            shared_counts: HashMap::new(),
            namespaces: NamespaceInterner::default(),
        }
    }

    fn release_scopes(&mut self, scopes: &L1AuthScopes) {
        scopes.for_each_ns_id(|ns_id| self.namespaces.dec(ns_id));
    }

    fn inc_shared(&mut self, key: &L1Key) {
        if let L1Partition::Shared { .. } = &key.0 {
            *self
                .shared_counts
                .entry(key.1)
                .or_default()
                .entry(key.2.clone())
                .or_insert(0) += 1;
        }
    }

    fn dec_shared(&mut self, key: &L1Key) {
        if let L1Partition::Shared { .. } = &key.0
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
            self.release_scopes(&prev.authorized_scopes);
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
                self.namespaces.clear();
                return;
            };
            let evicted_weight = evicted_entry.weight(l1_key_overhead(&evicted_key));
            self.current_bytes = self.current_bytes.saturating_sub(evicted_weight);
            self.dec_shared(&evicted_key);
            self.release_scopes(&evicted_entry.authorized_scopes);
        }
        if self.current_bytes > self.max_bytes
            && let Some(entry) = self.map.get_mut(keep_key)
        {
            while self.current_bytes > self.max_bytes {
                let evicted = match keep_scope {
                    Some(scope_hex) => entry.authorized_scopes.pop_lru_except(scope_hex),
                    None => entry.authorized_scopes.pop_lru_any(),
                };
                let Some((reclaimed, evicted_ns_id)) = evicted else {
                    break;
                };
                self.namespaces.dec(evicted_ns_id);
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
        auth_scope: Option<(&str, &str)>,
    ) -> bool {
        let key_overhead = l1_key_overhead(&key);
        let min_scope_weight =
            auth_scope.map_or(0, |(_, scope_hex)| l1_scope_auth_weight(scope_hex));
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
            if let Some((namespace_hex, scope_hex)) = auth_scope
                && !entry.authorized_scopes.contains_and_touch(scope_hex)
            {
                let ns_id = self.namespaces.intern_or_inc(namespace_hex);
                let added = entry.authorized_scopes.insert_new(scope_hex, ns_id);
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
            if let Some((namespace_hex, scope_hex)) = auth_scope {
                let ns_id = self.namespaces.intern_or_inc(namespace_hex);
                entry.scopes_bytes = entry.authorized_scopes.insert_new(scope_hex, ns_id);
            }
            let entry_weight = entry.weight(key_overhead);
            let prev = self.map.put(key.clone(), entry);
            debug_assert!(prev.is_none());
            self.current_bytes = self.current_bytes.saturating_add(entry_weight);
        }
        self.evict_to_budget(&key, auth_scope.map(|(_, scope_hex)| scope_hex));
        true
    }

    pub(super) fn authorize_existing(
        &mut self,
        key: &L1Key,
        namespace_hex: &str,
        scope_hex: &str,
    ) -> bool {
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
        if !entry.authorized_scopes.contains_and_touch(scope_hex) {
            let ns_id = self.namespaces.intern_or_inc(namespace_hex);
            let added = entry.authorized_scopes.insert_new(scope_hex, ns_id);
            entry.scopes_bytes = entry.scopes_bytes.saturating_add(added);
            self.current_bytes = self.current_bytes.saturating_add(added);
            self.evict_to_budget(key, Some(scope_hex));
        }
        true
    }

    #[cfg(test)]
    pub(super) fn debug_recomputed_bytes(&self) -> usize {
        let mut expected_ns_counts: HashMap<u64, usize> = HashMap::new();
        let total = self
            .map
            .iter()
            .map(|(k, entry)| {
                debug_assert_eq!(
                    entry.scopes_bytes,
                    entry.authorized_scopes.recomputed_bytes()
                );
                entry.authorized_scopes.for_each_ns_id(|ns_id| {
                    *expected_ns_counts.entry(ns_id).or_insert(0) += 1;
                });
                entry.weight(l1_key_overhead(k))
            })
            .fold(0usize, usize::saturating_add);
        self.namespaces.debug_assert_matches(&expected_ns_counts);
        total
    }

    #[cfg(test)]
    pub(super) fn scope_auth_count(&self, key: &L1Key) -> usize {
        self.map
            .peek(key)
            .map_or(0, |entry| entry.authorized_scopes.len())
    }

    pub(super) fn evict_namespace(&mut self, namespace_hex: &str) {
        let target_ns_id = self.namespaces.lookup_id(namespace_hex);
        let mut doomed: Vec<L1Key> = Vec::new();
        let mut stripped_scopes = 0usize;
        for (key, entry) in self.map.iter_mut() {
            match &key.0 {
                L1Partition::Scoped {
                    namespace_hex: ns, ..
                } if ns == namespace_hex => {
                    doomed.push(key.clone());
                }
                L1Partition::Shared { .. } => {
                    if let Some(ns_id) = target_ns_id {
                        let (reclaimed, removed) = entry.authorized_scopes.remove_namespace(ns_id);
                        if removed > 0 {
                            entry.scopes_bytes = entry.scopes_bytes.saturating_sub(reclaimed);
                            self.current_bytes = self.current_bytes.saturating_sub(reclaimed);
                            stripped_scopes = stripped_scopes.saturating_add(removed);
                            if entry.authorized_scopes.is_empty() {
                                doomed.push(key.clone());
                            }
                        }
                    }
                }
                _ => {}
            }
        }
        if let Some(ns_id) = target_ns_id {
            self.namespaces.dec_by(ns_id, stripped_scopes);
            debug_assert!(self.namespaces.lookup_id(namespace_hex).is_none());
        }
        for key in doomed {
            self.remove(&key);
        }
    }
}

pub(super) type InflightKey = (u64, String, ObjectKind, Vec<u8>);

#[derive(Clone)]
pub(super) enum FlightOutcome {
    Ok(Bytes),
    Err(Arc<tonic::Status>),
    /// Upstream returned `UNAUTHENTICATED` for the leader's credential fingerprint. Coalesced
    /// waiters with the same `auth_fingerprint` fail immediately without re-hitting upstream,
    /// while waiters presenting a different credential (such as a newly rotated token sharing the
    /// same verified caller scope) promote and retry upstream with their own credential.
    Unauthenticated {
        status: Arc<tonic::Status>,
        auth_fingerprint: [u8; 32],
    },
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
    pub(super) key: Option<InflightKey>,
    pub(super) result: watch::Sender<Option<FlightOutcome>>,
}

impl SingleflightGuard<'_> {
    fn remove_entry(&mut self) {
        if let Some(key) = self.key.take() {
            self.inflight
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .remove(&key);
        }
    }

    pub(super) fn publish(mut self, fetched: &Bytes) {
        self.remove_entry();
        self.result
            .send_replace(Some(FlightOutcome::Ok(fetched.clone())));
    }

    pub(super) fn publish_err(mut self, err: &tonic::Status) {
        self.remove_entry();
        self.result
            .send_replace(Some(FlightOutcome::Err(Arc::new(clone_status(err)))));
    }

    pub(super) fn publish_unauthenticated(
        mut self,
        err: &tonic::Status,
        auth_fingerprint: [u8; 32],
    ) {
        self.remove_entry();
        self.result
            .send_replace(Some(FlightOutcome::Unauthenticated {
                status: Arc::new(clone_status(err)),
                auth_fingerprint,
            }));
    }
}

impl Drop for SingleflightGuard<'_> {
    fn drop(&mut self) {
        // Remove the map entry (if not already removed by `publish*`) before dropping `result`,
        // which closes the channel so surviving waiters can elect a new leader without re-joining
        // this finished flight.
        self.remove_entry();
    }
}

pub(super) enum Flight<'a> {
    Leader(SingleflightGuard<'a>),
    Waiter(watch::Receiver<Option<FlightOutcome>>),
}

/// `(namespace_hex, scope_hex, kind, id_bytes)` authorization key.
pub(super) type AuthKey = (String, String, ObjectKind, Vec<u8>);

impl CacheInner {
    pub(super) fn l1_key(scope: &CacheScope, kind: ObjectKind, id_bytes: &[u8]) -> L1Key {
        if kind.is_scoped() {
            (
                L1Partition::Scoped {
                    namespace_hex: scope.namespace_hex.clone(),
                    scope_hex: scope.scope_hex.clone(),
                },
                kind,
                id_bytes.to_vec(),
            )
        } else {
            (
                L1Partition::Shared {
                    upstream_hex: scope.upstream_hex.clone(),
                },
                kind,
                id_bytes.to_vec(),
            )
        }
    }

    pub(super) fn evict_namespace_memory(&self, namespace_hex: &str) {
        self.l1
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .evict_namespace(namespace_hex);
        if self.uses_l1_coupled_auth() {
            return;
        }
        let mut auth = self.authorized.lock().unwrap_or_else(|e| e.into_inner());
        let doomed: Vec<AuthKey> = auth
            .iter()
            .filter(|(k, _)| k.0 == namespace_hex)
            .map(|(k, _)| k.clone())
            .collect();
        for key in doomed {
            auth.pop(&key);
        }
    }

    pub(super) fn authorize_scope(&self, scope: &CacheScope, kind: ObjectKind, id_bytes: &[u8]) {
        if !is_valid_object_id(id_bytes)
            || kind.is_scoped()
            || self.is_pending_purge(&scope.namespace_hex)
        {
            return;
        }
        let guard = self.scope_io_lock.read().unwrap_or_else(|e| e.into_inner());
        self.authorize_scope_locked(scope, kind, id_bytes, true, &guard);
    }

    pub(super) fn authorize_scope_locked(
        &self,
        scope: &CacheScope,
        kind: ObjectKind,
        id_bytes: &[u8],
        persist_marker: bool,
        _guard: &std::sync::RwLockReadGuard<'_, ()>,
    ) {
        if !is_valid_object_id(id_bytes)
            || kind.is_scoped()
            || self.is_pending_purge(&scope.namespace_hex)
        {
            return;
        }
        if self.uses_l1_coupled_auth() {
            self.l1
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .authorize_existing(
                    &Self::l1_key(scope, kind, id_bytes),
                    &scope.namespace_hex,
                    &scope.scope_hex,
                );
            return;
        }
        let key = (
            scope.namespace_hex.clone(),
            scope.scope_hex.clone(),
            kind,
            id_bytes.to_vec(),
        );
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
            && let Some(marker) = self.scoped_path(scope, kind, id_bytes)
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
            if persisted && !self.is_pending_purge(&scope.namespace_hex) {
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
        if !is_valid_object_id(id_bytes) || self.is_pending_purge(&scope.namespace_hex) {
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
        let key = (
            scope.namespace_hex.clone(),
            scope.scope_hex.clone(),
            kind,
            id_bytes.to_vec(),
        );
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
        if !is_valid_object_id(id_bytes) || self.is_pending_purge(&scope.namespace_hex) {
            return false;
        }
        if kind.is_scoped() {
            return true;
        }
        if self.uses_l1_coupled_auth() {
            return self.is_authorized_in_memory(scope, kind, id_bytes);
        }
        if self.is_authorized_in_memory(scope, kind, id_bytes) {
            return true;
        }
        let guard = self.scope_io_lock.read().unwrap_or_else(|e| e.into_inner());
        self.is_authorized_locked(scope, kind, id_bytes, &guard)
    }

    pub(super) fn is_authorized_locked(
        &self,
        scope: &CacheScope,
        kind: ObjectKind,
        id_bytes: &[u8],
        _guard: &std::sync::RwLockReadGuard<'_, ()>,
    ) -> bool {
        if !is_valid_object_id(id_bytes) || self.is_pending_purge(&scope.namespace_hex) {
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
        let key = (
            scope.namespace_hex.clone(),
            scope.scope_hex.clone(),
            kind,
            id_bytes.to_vec(),
        );
        if self
            .authorized
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&key)
            .is_some()
        {
            return true;
        }
        // Caller already holds `scope_io_lock.read()` via `_guard`; re-acquiring it here would
        // deadlock against a queued writer on Linux's writer-preferring `RwLock`.
        let Some(marker) = self.scoped_path(scope, kind, id_bytes) else {
            return false;
        };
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
        expected_epoch: Option<u64>,
    ) -> bool {
        if !is_valid_object_id(id_bytes) {
            return false;
        }
        let inserted =
            self.insert_verified_with_epoch(scope, kind, id_bytes, payload, expected_epoch);
        if inserted {
            self.write_through_objects.fetch_add(1, Ordering::Relaxed);
        }
        inserted
    }

    /// Validates `payload`, persists to L2 and/or L1, and authorizes `scope` only if at least
    /// one cache tier retained the object. Returns `false` if validation fails, `purge_epoch`
    /// advanced past `expected_epoch`, or neither tier stored the payload.
    pub(super) fn insert_verified_with_epoch(
        &self,
        scope: &CacheScope,
        kind: ObjectKind,
        id_bytes: &[u8],
        payload: &Bytes,
        expected_epoch: Option<u64>,
    ) -> bool {
        if !is_valid_object_id(id_bytes) {
            return false;
        }
        if !l2_payload_is_valid(kind, id_bytes, payload) {
            tracing::warn!("not caching invalid {kind:?} {}", hex::encode(id_bytes));
            return false;
        }
        let guard = self.scope_io_lock.read().unwrap_or_else(|e| e.into_inner());
        if self.is_pending_purge(&scope.namespace_hex)
            || expected_epoch.is_some_and(|e| self.purge_epoch.load(Ordering::Acquire) != e)
        {
            return false;
        }
        if self.uses_l1_coupled_auth() {
            let auth_scope = (!kind.is_scoped())
                .then_some((scope.namespace_hex.as_str(), scope.scope_hex.as_str()));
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
        self.authorize_scope_locked(scope, kind, id_bytes, l2_present, &guard);
        true
    }

    pub(super) fn lookup_l1_if_authorized_in_memory(
        &self,
        scope: &CacheScope,
        kind: ObjectKind,
        id_bytes: &[u8],
    ) -> Option<Bytes> {
        if !is_valid_object_id(id_bytes) || self.is_pending_purge(&scope.namespace_hex) {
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
        if !is_valid_object_id(id_bytes) {
            return None;
        }
        if self.uses_l1_coupled_auth() {
            return self.lookup_l1_if_authorized_in_memory(scope, kind, id_bytes);
        }
        if let Some(hit) = self.lookup_l1_if_authorized_in_memory(scope, kind, id_bytes) {
            return Some(hit);
        }
        let guard = self.scope_io_lock.read().unwrap_or_else(|e| e.into_inner());
        if !self.is_authorized_locked(scope, kind, id_bytes, &guard) {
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
        if self.is_pending_purge(&scope.namespace_hex) {
            return None;
        }
        maybe_refresh_l2_mtime(&file, &path, &meta);
        self.l2_hits.fetch_add(1, Ordering::Relaxed);
        let b = Bytes::from(bytes);
        self.l1
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .put(key, b.clone());
        Some(b)
    }
}
