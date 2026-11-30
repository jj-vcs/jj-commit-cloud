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

//! Bounded per-replica registry of un-snapshotted `WriteChanges` entries.
//!
//! # Authority and Crash-Safety Ordering
//! Entries hold only object IDs: file and symlink content is persisted through
//! `CompositeStore` before an entry is recorded, so a snapshot never references missing
//! content. The registry itself is volatile; losing it (restart, eviction, or a request routed
//! to another replica) drops un-snapshotted paths, which the client detects as a sequence gap
//! or a `min_seq` timeout and repairs with a rescan.
//!
//! # Concurrency and Merge Invariants
//! One mutex guards all workspaces; `record` re-checks `first_seq == applied_seq + 1` under
//! the lock, so concurrent writers to one workspace cannot interleave. Snapshots remove only
//! entries whose `seq` they consumed, keeping later writes to the same path.

use std::collections::{BTreeMap, HashMap};
use std::sync::Mutex;
use std::time::{Duration, Instant};

use jj_lib::backend::CommitId;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum PendingKind {
    File,
    Executable,
    Symlink,
    Delete,
}

#[derive(Clone, Debug)]
pub(crate) struct PendingChange {
    pub path: String,
    pub seq: i64,
    pub kind: PendingKind,
    pub object_id: Option<Vec<u8>>,
    pub size_bytes: i64,
}

#[derive(Default)]
struct WorkspacePending {
    applied_seq: i64,
    changes: BTreeMap<String, PendingChange>,
    pending_bytes: i64,
    /// `@` as last reported to the client, which is what its disk reflects (plus pending
    /// changes). `None` when this replica has not served the workspace yet.
    last_wc_commit: Option<CommitId>,
    last_used: Option<Instant>,
}

/// Snapshot of a workspace's pending entries taken before a transaction.
pub(crate) struct PendingSnapshot {
    pub changes: Vec<PendingChange>,
    pub max_seq: Option<i64>,
    pub last_wc_commit: Option<CommitId>,
}

pub(crate) struct WriteOutcome {
    pub applied_seq: i64,
    pub pending_bytes: i64,
}

pub(crate) struct PendingRegistry {
    inner: Mutex<HashMap<String, WorkspacePending>>,
    notify: tokio::sync::Notify,
    max_pending_bytes: i64,
    max_workspaces: usize,
}

impl PendingRegistry {
    pub fn new(max_pending_bytes: i64, max_workspaces: usize) -> Self {
        Self {
            inner: Mutex::new(HashMap::new()),
            notify: tokio::sync::Notify::new(),
            max_pending_bytes,
            max_workspaces: max_workspaces.max(1),
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, HashMap<String, WorkspacePending>> {
        self.inner.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Makes room for one more workspace entry by evicting the least recently used workspace
    /// that holds no pending changes.
    fn ensure_capacity(
        map: &mut HashMap<String, WorkspacePending>,
        max: usize,
    ) -> Result<(), tonic::Status> {
        if map.len() < max {
            return Ok(());
        }
        let victim = map
            .iter()
            .filter(|(_, ws)| ws.changes.is_empty())
            .min_by_key(|(_, ws)| ws.last_used)
            .map(|(k, _)| k.clone());
        match victim {
            Some(k) => {
                map.remove(&k);
                Ok(())
            }
            None => Err(tonic::Status::resource_exhausted(
                "too many workspaces hold un-snapshotted changes on this replica; retry after a snapshot",
            )),
        }
    }

    pub fn applied_seq(&self, workspace_id: &str) -> i64 {
        self.lock().get(workspace_id).map_or(0, |ws| ws.applied_seq)
    }

    /// Validates that `first_seq` continues the workspace's sequence without recording.
    pub fn check_next_seq(&self, workspace_id: &str, first_seq: i64) -> Result<(), tonic::Status> {
        let applied = self.applied_seq(workspace_id);
        if first_seq != applied + 1 {
            return Err(seq_gap_status(workspace_id, first_seq, applied));
        }
        Ok(())
    }

    /// Records consecutive changes starting at `first_seq`.
    pub fn record(
        &self,
        workspace_id: &str,
        first_seq: i64,
        entries: Vec<PendingChange>,
    ) -> Result<WriteOutcome, tonic::Status> {
        let outcome = {
            let mut map = self.lock();
            if !map.contains_key(workspace_id) {
                Self::ensure_capacity(&mut map, self.max_workspaces)?;
            }
            let ws = map.entry(workspace_id.to_string()).or_default();
            if first_seq != ws.applied_seq + 1 {
                return Err(seq_gap_status(workspace_id, first_seq, ws.applied_seq));
            }
            let mut candidate = ws.changes.clone();
            let count = entries.len() as i64;
            for e in entries {
                candidate.insert(e.path.clone(), e);
            }
            let pending_bytes: i64 = candidate.values().map(|c| c.size_bytes).sum();
            if pending_bytes > self.max_pending_bytes {
                return Err(tonic::Status::resource_exhausted(format!(
                    "workspace {workspace_id:?} pending change list ({pending_bytes} bytes) exceeds \
                     the {} byte limit; snapshot with a Query or RunActions and retry",
                    self.max_pending_bytes
                )));
            }
            ws.changes = candidate;
            ws.pending_bytes = pending_bytes;
            ws.applied_seq += count;
            ws.last_used = Some(Instant::now());
            WriteOutcome {
                applied_seq: ws.applied_seq,
                pending_bytes,
            }
        };
        self.notify.notify_waiters();
        Ok(outcome)
    }

    /// Waits until `applied_seq >= min_seq` or `timeout` elapses.
    pub async fn wait_for_seq(
        &self,
        workspace_id: &str,
        min_seq: i64,
        timeout: Duration,
    ) -> Result<(), tonic::Status> {
        if min_seq <= 0 {
            return Ok(());
        }
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            let notified = self.notify.notified();
            let applied = self.applied_seq(workspace_id);
            if applied >= min_seq {
                return Ok(());
            }
            let now = tokio::time::Instant::now();
            if now >= deadline {
                return Err(tonic::Status::deadline_exceeded(format!(
                    "timed out waiting for WriteChanges through seq {min_seq} on workspace \
                     {workspace_id:?} (this replica has applied seq {applied}); pending changes are \
                     held by the replica that received them"
                )));
            }
            let _ = tokio::time::timeout((deadline - now).min(Duration::from_millis(50)), notified)
                .await;
        }
    }

    pub fn snapshot(&self, workspace_id: &str) -> PendingSnapshot {
        let map = self.lock();
        match map.get(workspace_id) {
            Some(ws) => PendingSnapshot {
                changes: ws.changes.values().cloned().collect(),
                max_seq: ws.changes.values().map(|c| c.seq).max(),
                last_wc_commit: ws.last_wc_commit.clone(),
            },
            None => PendingSnapshot {
                changes: Vec::new(),
                max_seq: None,
                last_wc_commit: None,
            },
        }
    }

    /// Drops entries consumed by a published snapshot (`seq <= max_seq`) and remembers the
    /// `@` reported back to the client.
    pub fn finish_snapshot(
        &self,
        workspace_id: &str,
        max_seq: Option<i64>,
        wc_commit: CommitId,
    ) -> Result<(), tonic::Status> {
        let mut map = self.lock();
        if !map.contains_key(workspace_id) {
            Self::ensure_capacity(&mut map, self.max_workspaces)?;
        }
        let ws = map.entry(workspace_id.to_string()).or_default();
        if let Some(max_seq) = max_seq {
            ws.changes.retain(|_, c| c.seq > max_seq);
            ws.pending_bytes = ws.changes.values().map(|c| c.size_bytes).sum();
        }
        ws.last_wc_commit = Some(wc_commit);
        ws.last_used = Some(Instant::now());
        Ok(())
    }

    pub fn remove(&self, workspace_id: &str) {
        self.lock().remove(workspace_id);
    }

    pub fn remove_repo(&self, repo_id: &str) {
        let prefix = format!("{repo_id}/");
        self.lock().retain(|k, _| !k.starts_with(&prefix));
    }
}

fn seq_gap_status(workspace_id: &str, first_seq: i64, applied: i64) -> tonic::Status {
    tonic::Status::failed_precondition(format!(
        "sequence gap or out-of-order WriteChanges on {workspace_id:?}: first_seq={first_seq}, \
         expected {}",
        applied + 1
    ))
}
