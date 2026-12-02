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

//! `jj_lib::op_store::OpStore` adapter over `OpStoreService` gRPC RPCs.
//!
//! # Authority and Crash-Safety Ordering
//! `write_view` persists a repository `View` snapshot before `write_operation` persists
//! the `Operation` referencing that `ViewId`. Neither mutation becomes active until
//! `JjServerOpHeadsStore::update_op_heads` advances the repository's operation heads.
//!
//! # Concurrency and Merge Invariants
//! Views and operations are immutable and content-addressed by 16-byte truncated SHA-1
//! digests computed server-side over key-sorted maps.
//!
//! # Cross-Process and RPC Boundaries
//! Resolves short operation hex prefixes via `ResolveOperationPrefix` so CLI commands
//! such as `jj op show <prefix>` execute server-side range scans without full log downloads.
//! Milestone 1 `View` proto has no wire fields for tags (`local_tags`, `remote_views[*].tags`)
//! or Git refs (`git_refs`, `git_heads`), and encodes `remote_bookmarks` keys as
//! `"<bookmark>@<remote>"` decoded with `rsplit_once('@')`. `view_to_proto` and
//! `view_from_proto` fail closed with `OpStoreError::Other` rather than silently dropping
//! unsupported fields, accepting empty keys or `'@'` in remote names, or misparsing keys.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fmt::Debug;
use std::path::Path;
use std::sync::Arc;
use std::time::SystemTime;

use async_trait::async_trait;
use jj_lib::backend::{CommitId, MillisSinceEpoch, Timestamp};
use jj_lib::object_id::{HexPrefix, ObjectId, PrefixResolution};
use jj_lib::op_store::{
    OpStore, OpStoreError, OpStoreResult, Operation, OperationId, OperationMetadata, RefTarget,
    RemoteRef, RemoteRefState, RemoteView, TimestampRange, View, ViewId,
};
use jj_lib::ref_name::{RefNameBuf, RemoteNameBuf, WorkspaceNameBuf};
use jj_server_common::op_store::*;

use crate::util::{JjServerConfig, run_on_tokio};
use crate::write_batcher::WriteBatcher;

fn append_length_prefixed_bytes(buf: &mut Vec<u8>, bytes: &[u8]) {
    buf.extend_from_slice(&(bytes.len() as u64).to_le_bytes());
    buf.extend_from_slice(bytes);
}

fn append_length_prefixed_str(buf: &mut Vec<u8>, s: &str) {
    append_length_prefixed_bytes(buf, s.as_bytes());
}

/// Computes the canonical 16-byte `OperationId` digest matching `server::hash_utils::hash_operation`.
pub fn hash_operation(op: &jj_server_common::op_store::Operation) -> Result<Vec<u8>, String> {
    let mut buf = Vec::new();
    append_length_prefixed_bytes(&mut buf, &op.view_id);
    buf.extend_from_slice(&(op.parents.len() as u64).to_le_bytes());
    for p in &op.parents {
        append_length_prefixed_bytes(&mut buf, p);
    }
    if let Some(meta) = &op.metadata {
        buf.push(1);
        buf.extend_from_slice(&meta.start_time_millis.to_le_bytes());
        buf.extend_from_slice(&meta.end_time_millis.to_le_bytes());
        append_length_prefixed_str(&mut buf, &meta.description);
        append_length_prefixed_str(&mut buf, &meta.hostname);
        append_length_prefixed_str(&mut buf, &meta.username);
        buf.push(meta.is_snapshot as u8);
        if let Some(ws) = &meta.workspace_name {
            buf.push(1);
            append_length_prefixed_str(&mut buf, ws);
        } else {
            buf.push(0);
        }
        let sorted_attrs: BTreeMap<_, _> = meta.attributes.iter().collect();
        buf.extend_from_slice(&(sorted_attrs.len() as u64).to_le_bytes());
        for (k, v) in sorted_attrs {
            append_length_prefixed_str(&mut buf, k);
            append_length_prefixed_str(&mut buf, v);
        }
    } else {
        buf.push(0);
    }
    buf.push(op.commit_predecessors_set as u8);
    let mut sorted_preds: Vec<_> = op.commit_predecessors.iter().collect();
    sorted_preds.sort_by(|a, b| a.commit_id.cmp(&b.commit_id));
    buf.extend_from_slice(&(sorted_preds.len() as u64).to_le_bytes());
    for pred in sorted_preds {
        append_length_prefixed_bytes(&mut buf, &pred.commit_id);
        buf.extend_from_slice(&(pred.predecessor_ids.len() as u64).to_le_bytes());
        for p_id in &pred.predecessor_ids {
            append_length_prefixed_bytes(&mut buf, p_id);
        }
    }
    let hash = gix::objs::compute_hash(gix::hash::Kind::Sha1, gix::objs::Kind::Blob, &buf)
        .map_err(|e| format!("SHA-1 digest computation error: {e}"))?;
    Ok(hash.as_bytes()[..jj_server_common::OPERATION_ID_LENGTH].to_vec())
}

/// Computes the canonical 16-byte `ViewId` digest matching `server::hash_utils::hash_view`.
pub fn hash_view(view: &jj_server_common::op_store::View) -> Result<Vec<u8>, String> {
    let mut buf = Vec::new();
    let mut head_ids = view.head_ids.clone();
    head_ids.sort();
    head_ids.dedup();
    buf.extend_from_slice(&(head_ids.len() as u64).to_le_bytes());
    for head in &head_ids {
        append_length_prefixed_bytes(&mut buf, head);
    }

    let sorted_wc: BTreeMap<_, _> = view.wc_commit_ids.iter().collect();
    buf.extend_from_slice(&(sorted_wc.len() as u64).to_le_bytes());
    for (k, v) in sorted_wc {
        append_length_prefixed_str(&mut buf, k);
        append_length_prefixed_bytes(&mut buf, v);
    }

    let append_ref_target = |buf: &mut Vec<u8>, target: &jj_server_common::op_store::RefTarget| {
        buf.extend_from_slice(&(target.removes.len() as u64).to_le_bytes());
        for term in &target.removes {
            append_length_prefixed_bytes(buf, &term.commit_id);
        }
        buf.extend_from_slice(&(target.adds.len() as u64).to_le_bytes());
        for term in &target.adds {
            append_length_prefixed_bytes(buf, &term.commit_id);
        }
    };

    let sorted_bookmarks: BTreeMap<_, _> = view.local_bookmarks.iter().collect();
    buf.extend_from_slice(&(sorted_bookmarks.len() as u64).to_le_bytes());
    for (name, target) in sorted_bookmarks {
        append_length_prefixed_str(&mut buf, name);
        append_ref_target(&mut buf, target);
    }

    let sorted_remotes: BTreeMap<_, _> = view.remote_bookmarks.iter().collect();
    buf.extend_from_slice(&(sorted_remotes.len() as u64).to_le_bytes());
    for (name, remote_ref) in sorted_remotes {
        append_length_prefixed_str(&mut buf, name);
        buf.push(remote_ref.is_tracked as u8);
        if let Some(target) = &remote_ref.target {
            buf.push(1);
            append_ref_target(&mut buf, target);
        } else {
            buf.push(0);
        }
    }

    let hash = gix::objs::compute_hash(gix::hash::Kind::Sha1, gix::objs::Kind::Blob, &buf)
        .map_err(|e| format!("SHA-1 digest computation error: {e}"))?;
    Ok(hash.as_bytes()[..jj_server_common::VIEW_ID_LENGTH].to_vec())
}

fn parse_commit_id(bytes: &[u8], field: &str) -> OpStoreResult<CommitId> {
    if bytes.len() != jj_server_common::COMMIT_ID_LENGTH {
        return Err(OpStoreError::Other(
            format!(
                "{field} must be {} bytes (got {} bytes)",
                jj_server_common::COMMIT_ID_LENGTH,
                bytes.len()
            )
            .into(),
        ));
    }
    Ok(CommitId::from_bytes(bytes))
}

fn parse_operation_id(bytes: &[u8], field: &str) -> OpStoreResult<OperationId> {
    if bytes.len() != jj_server_common::OPERATION_ID_LENGTH {
        return Err(OpStoreError::Other(
            format!(
                "{field} must be {} bytes (got {} bytes)",
                jj_server_common::OPERATION_ID_LENGTH,
                bytes.len()
            )
            .into(),
        ));
    }
    Ok(OperationId::from_bytes(bytes))
}

fn parse_view_id(bytes: &[u8], field: &str) -> OpStoreResult<ViewId> {
    if bytes.len() != jj_server_common::VIEW_ID_LENGTH {
        return Err(OpStoreError::Other(
            format!(
                "{field} must be {} bytes (got {} bytes)",
                jj_server_common::VIEW_ID_LENGTH,
                bytes.len()
            )
            .into(),
        ));
    }
    Ok(ViewId::from_bytes(bytes))
}

fn map_op_store_err(err: Box<dyn std::error::Error + Send + Sync>) -> OpStoreError {
    match err.downcast::<OpStoreError>() {
        Ok(op_err) => *op_err,
        Err(other) => OpStoreError::Other(other),
    }
}

fn ref_target_to_proto(target: &RefTarget) -> jj_server_common::op_store::RefTarget {
    let removes = target
        .present_removes()
        .map(|id| jj_server_common::op_store::RefTargetTerm {
            commit_id: id.as_bytes().to_vec(),
        })
        .collect();
    let adds = target
        .present_adds()
        .map(|id| jj_server_common::op_store::RefTargetTerm {
            commit_id: id.as_bytes().to_vec(),
        })
        .collect();
    jj_server_common::op_store::RefTarget { removes, adds }
}

pub fn ref_target_from_proto(
    target: &jj_server_common::op_store::RefTarget,
) -> OpStoreResult<RefTarget> {
    let removed_ids = target
        .removes
        .iter()
        .map(|t| parse_commit_id(&t.commit_id, "RefTarget.removes.commit_id"))
        .collect::<OpStoreResult<Vec<_>>>()?;
    let added_ids = target
        .adds
        .iter()
        .map(|t| parse_commit_id(&t.commit_id, "RefTarget.adds.commit_id"))
        .collect::<OpStoreResult<Vec<_>>>()?;
    Ok(RefTarget::from_legacy_form(removed_ids, added_ids))
}

pub fn operation_to_proto(op: &Operation) -> jj_server_common::op_store::Operation {
    let metadata = jj_server_common::op_store::OperationMetadata {
        start_time_millis: op.metadata.time.start.timestamp.0,
        end_time_millis: op.metadata.time.end.timestamp.0,
        description: op.metadata.description.clone(),
        hostname: op.metadata.hostname.clone(),
        username: op.metadata.username.clone(),
        is_snapshot: op.metadata.is_snapshot,
        workspace_name: op
            .metadata
            .workspace_name
            .as_ref()
            .map(|w| w.as_str().to_string()),
        attributes: op
            .metadata
            .attributes
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect(),
    };
    let commit_predecessors = match &op.commit_predecessors {
        Some(map) => map
            .iter()
            .map(|(k, v)| jj_server_common::op_store::CommitPredecessors {
                commit_id: k.as_bytes().to_vec(),
                predecessor_ids: v.iter().map(|id| id.as_bytes().to_vec()).collect(),
            })
            .collect(),
        None => vec![],
    };

    jj_server_common::op_store::Operation {
        view_id: op.view_id.as_bytes().to_vec(),
        parents: op.parents.iter().map(|p| p.as_bytes().to_vec()).collect(),
        metadata: Some(metadata),
        commit_predecessors,
        commit_predecessors_set: op.commit_predecessors.is_some(),
    }
}

pub fn operation_from_proto(
    mut op: jj_server_common::op_store::Operation,
) -> OpStoreResult<Operation> {
    let view_id = parse_view_id(&op.view_id, "Operation.view_id")?;
    let parents = op
        .parents
        .iter()
        .map(|p| parse_operation_id(p, "Operation.parents"))
        .collect::<OpStoreResult<Vec<_>>>()?;
    if parents.is_empty() && view_id.as_bytes() != jj_server_common::ROOT_VIEW_ID_BYTES {
        return Err(OpStoreError::Other(
            "non-root Operation.parents must not be empty".into(),
        ));
    }
    let mut seen_parents = HashSet::with_capacity(parents.len());
    let mut has_root_parent = false;
    for p in &parents {
        if !seen_parents.insert(p) {
            return Err(OpStoreError::Other(
                "Operation.parents must not contain duplicate parent IDs".into(),
            ));
        }
        if p.as_bytes() == jj_server_common::ROOT_OPERATION_ID_BYTES {
            has_root_parent = true;
        }
    }
    if has_root_parent && parents.len() > 1 {
        return Err(OpStoreError::Other(
            "ROOT_OPERATION_ID may only appear as the sole parent in Operation.parents".into(),
        ));
    }
    let meta = op.metadata.take().unwrap_or_default();
    let start_ts = Timestamp {
        timestamp: MillisSinceEpoch(meta.start_time_millis),
        tz_offset: 0,
    };
    let end_ts = Timestamp {
        timestamp: MillisSinceEpoch(meta.end_time_millis),
        tz_offset: 0,
    };
    let metadata = OperationMetadata {
        time: TimestampRange {
            start: start_ts,
            end: end_ts,
        },
        description: meta.description,
        hostname: meta.hostname,
        username: meta.username,
        is_snapshot: meta.is_snapshot,
        workspace_name: meta.workspace_name.map(WorkspaceNameBuf::from),
        attributes: meta.attributes.into_iter().collect(),
    };
    let commit_predecessors = if op.commit_predecessors_set {
        let mut map = BTreeMap::new();
        for p in op.commit_predecessors {
            let key = parse_commit_id(&p.commit_id, "Operation.commit_predecessors.commit_id")?;
            let val = p
                .predecessor_ids
                .iter()
                .map(|id| parse_commit_id(id, "Operation.commit_predecessors.predecessor_ids"))
                .collect::<OpStoreResult<Vec<_>>>()?;
            if map.insert(key.clone(), val).is_some() {
                return Err(OpStoreError::Other(
                    format!(
                        "Operation.commit_predecessors contains duplicate commit_id {}",
                        key.hex()
                    )
                    .into(),
                ));
            }
        }
        Some(map)
    } else if !op.commit_predecessors.is_empty() {
        return Err(OpStoreError::Other(
            "Operation.commit_predecessors must be empty when commit_predecessors_set is false"
                .into(),
        ));
    } else {
        None
    };

    Ok(Operation {
        view_id,
        parents,
        metadata,
        commit_predecessors,
    })
}

fn verified_operation_from_proto(
    id: &OperationId,
    op: jj_server_common::op_store::Operation,
) -> OpStoreResult<Operation> {
    if id.as_bytes() == jj_server_common::ROOT_OPERATION_ID_BYTES {
        if !op.parents.is_empty() {
            return Err(OpStoreError::Other(
                "ReadOperation root operation must not have parents".into(),
            ));
        }
        if op.view_id.as_slice() != jj_server_common::ROOT_VIEW_ID_BYTES {
            return Err(OpStoreError::Other(
                format!(
                    "ReadOperation root operation view_id {} must equal ROOT_VIEW_ID",
                    hex::encode(&op.view_id),
                )
                .into(),
            ));
        }
    } else if op.parents.is_empty() {
        return Err(OpStoreError::Other(
            format!(
                "ReadOperation non-root operation {} must have at least one parent",
                id.hex()
            )
            .into(),
        ));
    }
    operation_from_proto(op)
}

fn validate_commit_id_len(id: &CommitId, field: &str) -> OpStoreResult<()> {
    if id.as_bytes().len() != jj_server_common::COMMIT_ID_LENGTH {
        return Err(OpStoreError::Other(
            format!(
                "{field} must be {} bytes (got {} bytes)",
                jj_server_common::COMMIT_ID_LENGTH,
                id.as_bytes().len()
            )
            .into(),
        ));
    }
    Ok(())
}

fn validate_ref_target_commit_ids(target: &RefTarget, field: &str) -> OpStoreResult<()> {
    for id in target.present_removes() {
        validate_commit_id_len(id, field)?;
    }
    for id in target.present_adds() {
        validate_commit_id_len(id, field)?;
    }
    Ok(())
}

pub fn view_to_proto(view: &View) -> OpStoreResult<jj_server_common::op_store::View> {
    if !view.local_tags.is_empty() {
        return Err(OpStoreError::Other(
            format!(
                "local_tags ({} entries) are not yet supported in JJ Server M1 View proto",
                view.local_tags.len()
            )
            .into(),
        ));
    }
    if !view.git_refs.is_empty() {
        return Err(OpStoreError::Other(
            format!(
                "git_refs ({} entries) are not yet supported in JJ Server M1 View proto",
                view.git_refs.len()
            )
            .into(),
        ));
    }
    if !view.git_heads.is_empty() {
        return Err(OpStoreError::Other(
            format!(
                "git_heads ({} entries) are not yet supported in JJ Server M1 View proto",
                view.git_heads.len()
            )
            .into(),
        ));
    }
    if view.head_ids.is_empty() {
        return Err(OpStoreError::Other(
            "View.head_ids must not be empty".into(),
        ));
    }

    let mut head_ids = Vec::with_capacity(view.head_ids.len());
    for id in &view.head_ids {
        validate_commit_id_len(id, "View.head_ids")?;
        head_ids.push(id.as_bytes().to_vec());
    }
    let mut wc_commit_ids = HashMap::with_capacity(view.wc_commit_ids.len());
    for (k, v) in &view.wc_commit_ids {
        if k.as_str().is_empty() {
            return Err(OpStoreError::Other(
                "wc_commit_ids key (workspace name) must not be empty".into(),
            ));
        }
        validate_commit_id_len(v, "View.wc_commit_ids")?;
        wc_commit_ids.insert(k.as_str().to_string(), v.as_bytes().to_vec());
    }
    let mut local_bookmarks = HashMap::with_capacity(view.local_bookmarks.len());
    for (k, v) in &view.local_bookmarks {
        if k.as_str().is_empty() {
            return Err(OpStoreError::Other(
                "local_bookmarks key (bookmark name) must not be empty".into(),
            ));
        }
        validate_ref_target_commit_ids(v, "View.local_bookmarks")?;
        if v.simplify().is_absent() {
            return Err(OpStoreError::Other(
                format!(
                    "View.local_bookmarks[{:?}] must not have an absent RefTarget",
                    k.as_str()
                )
                .into(),
            ));
        }
        local_bookmarks.insert(k.as_str().to_string(), ref_target_to_proto(v));
    }
    let mut remote_bookmarks = HashMap::new();
    for (remote_name, remote_view) in &view.remote_views {
        if remote_name.as_str().is_empty() {
            return Err(OpStoreError::Other("remote name must not be empty".into()));
        }
        if remote_name.as_str().contains('@') {
            return Err(OpStoreError::Other(
                format!(
                    "remote name '{}' contains '@', which is not supported in JJ Server M1 View remote_bookmarks encoding",
                    remote_name.as_str()
                )
                .into(),
            ));
        }
        if !remote_view.tags.is_empty() {
            return Err(OpStoreError::Other(
                format!(
                    "remote tags on remote '{}' ({} entries) are not yet supported in JJ Server M1 View proto",
                    remote_name.as_str(),
                    remote_view.tags.len()
                )
                .into(),
            ));
        }
        for (bookmark_name, remote_ref) in &remote_view.bookmarks {
            if bookmark_name.as_str().is_empty() {
                return Err(OpStoreError::Other(
                    format!(
                        "remote bookmark name on remote '{}' must not be empty",
                        remote_name.as_str()
                    )
                    .into(),
                ));
            }
            validate_ref_target_commit_ids(&remote_ref.target, "View.remote_bookmarks")?;
            let is_tracked = remote_ref.state == RemoteRefState::Tracked;
            if !is_tracked && remote_ref.target.simplify().is_absent() {
                return Err(OpStoreError::Other(
                    format!(
                        "View.remote_bookmarks['{}@{}'] must not have an absent RefTarget when untracked",
                        bookmark_name.as_str(),
                        remote_name.as_str()
                    )
                    .into(),
                ));
            }
            let key = format!("{}@{}", bookmark_name.as_str(), remote_name.as_str());
            remote_bookmarks.insert(
                key,
                jj_server_common::op_store::RemoteRef {
                    target: Some(ref_target_to_proto(&remote_ref.target)),
                    is_tracked,
                },
            );
        }
    }

    Ok(jj_server_common::op_store::View {
        head_ids,
        wc_commit_ids,
        local_bookmarks,
        remote_bookmarks,
    })
}

pub fn view_from_proto(view: jj_server_common::op_store::View) -> OpStoreResult<View> {
    if view.head_ids.is_empty() {
        return Err(OpStoreError::Other(
            "View.head_ids must not be empty".into(),
        ));
    }
    let head_ids = view
        .head_ids
        .iter()
        .map(|id| parse_commit_id(id, "View.head_ids"))
        .collect::<OpStoreResult<HashSet<_>>>()?;
    let wc_commit_ids = view
        .wc_commit_ids
        .into_iter()
        .map(|(k, v)| {
            if k.is_empty() {
                return Err(OpStoreError::Other(
                    "View.wc_commit_ids workspace name must not be empty".into(),
                ));
            }
            Ok((
                WorkspaceNameBuf::from(k),
                parse_commit_id(&v, "View.wc_commit_ids")?,
            ))
        })
        .collect::<OpStoreResult<_>>()?;
    let local_bookmarks = view
        .local_bookmarks
        .iter()
        .map(|(k, v)| {
            if k.is_empty() {
                return Err(OpStoreError::Other(
                    "View.local_bookmarks bookmark name must not be empty".into(),
                ));
            }
            let target = ref_target_from_proto(v)?.simplify();
            if target.is_absent() {
                return Err(OpStoreError::Other(
                    format!("View.local_bookmarks[{k:?}] must not have an absent RefTarget").into(),
                ));
            }
            Ok((RefNameBuf::from(k.as_str()), target))
        })
        .collect::<OpStoreResult<_>>()?;
    let mut remote_views: BTreeMap<RemoteNameBuf, RemoteView> = BTreeMap::new();
    for (key, remote_ref_proto) in &view.remote_bookmarks {
        let Some((b_str, r_str)) = key.rsplit_once('@') else {
            return Err(OpStoreError::Other(
                format!("View.remote_bookmarks key {key:?} must use '<bookmark>@<remote>' format")
                    .into(),
            ));
        };
        if b_str.is_empty() || r_str.is_empty() {
            return Err(OpStoreError::Other(
                format!(
                    "View.remote_bookmarks key {key:?} must have non-empty bookmark and remote names"
                )
                .into(),
            ));
        }
        let target_proto = remote_ref_proto.target.as_ref().ok_or_else(|| {
            OpStoreError::Other(
                format!("View.remote_bookmarks[{key:?}] must contain a RefTarget").into(),
            )
        })?;
        let target = ref_target_from_proto(target_proto)?.simplify();
        if !remote_ref_proto.is_tracked && target.is_absent() {
            return Err(OpStoreError::Other(
                format!(
                    "View.remote_bookmarks[{key:?}] must not have an absent RefTarget when untracked"
                )
                .into(),
            ));
        }
        let remote_ref = RemoteRef {
            target,
            state: if remote_ref_proto.is_tracked {
                RemoteRefState::Tracked
            } else {
                RemoteRefState::New
            },
        };
        let r_name = RemoteNameBuf::from(r_str);
        let b_name = RefNameBuf::from(b_str);
        remote_views
            .entry(r_name)
            .or_default()
            .bookmarks
            .insert(b_name, remote_ref);
    }

    Ok(View {
        head_ids,
        wc_commit_ids,
        local_bookmarks,
        local_tags: BTreeMap::new(),
        remote_views,
        git_refs: BTreeMap::new(),
        git_heads: BTreeMap::new(),
    })
}

#[derive(Debug)]
pub struct JjServerOpStore {
    server_url: String,
    repo_id: String,
    root_operation_id: OperationId,
    batcher: Option<Arc<WriteBatcher>>,
}

impl JjServerOpStore {
    pub fn name() -> &'static str {
        "jj_server"
    }

    pub fn new(repo_id: String, server_url: String) -> Self {
        Self {
            server_url,
            repo_id,
            root_operation_id: OperationId::from_bytes(&jj_server_common::ROOT_OPERATION_ID_BYTES),
            batcher: None,
        }
    }

    pub fn with_write_batcher(mut self, batcher: Arc<WriteBatcher>) -> Self {
        self.batcher = Some(batcher);
        self
    }

    pub fn load(store_path: &Path) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        let config = JjServerConfig::load_from_store(store_path)?;
        Ok(Self::new(config.repo_id, config.server_url))
    }
}

#[async_trait]
impl OpStore for JjServerOpStore {
    fn name(&self) -> &str {
        Self::name()
    }

    fn root_operation_id(&self) -> &OperationId {
        &self.root_operation_id
    }

    async fn read_view(&self, id: &ViewId) -> OpStoreResult<View> {
        if let Some(batcher) = &self.batcher
            && let Some(staged) = batcher.get_staged_view(id.as_bytes())
        {
            return view_from_proto(staged);
        }

        let server_url = self.server_url.clone();
        let repo_id = self.repo_id.clone();
        let view_id_bytes = id.as_bytes().to_vec();
        let view_id_hex = id.hex();

        run_on_tokio(async move {
            let mut client = crate::util::connect_op_store_client(server_url).await?;
            let response = match client
                .read_view(ReadViewRequest {
                    repo_id,
                    view_id: view_id_bytes.clone(),
                })
                .await
            {
                Ok(r) => r,
                Err(status) if status.code() == tonic::Code::NotFound => {
                    return Err(Box::new(OpStoreError::ObjectNotFound {
                        object_type: "view".into(),
                        hash: view_id_hex,
                        source: Some(status.into()),
                    })
                        as Box<dyn std::error::Error + Send + Sync>);
                }
                Err(status) => {
                    return Err(Box::new(status) as Box<dyn std::error::Error + Send + Sync>);
                }
            };
            let resp = response.into_inner();
            if !resp.view_id.is_empty() && resp.view_id != view_id_bytes {
                return Err(format!(
                    "ReadView response view_id {} did not match requested {view_id_hex}",
                    hex::encode(&resp.view_id),
                )
                .into());
            }
            let proto_view = resp
                .view
                .ok_or_else(|| "server response should have contained a view".to_string())?;
            Ok(view_from_proto(proto_view)?)
        })
        .await
        .map_err(map_op_store_err)
    }

    async fn write_view(&self, contents: &View) -> OpStoreResult<ViewId> {
        let proto_view = view_to_proto(contents)?;
        if let Some(batcher) = &self.batcher {
            let view_id = hash_view(&proto_view).map_err(|e| OpStoreError::Other(e.into()))?;
            batcher.stage_view(view_id.clone(), proto_view);
            return parse_view_id(&view_id, "WriteView local view_id");
        }

        let server_url = self.server_url.clone();
        let repo_id = self.repo_id.clone();

        run_on_tokio(async move {
            let mut client = crate::util::connect_op_store_client(server_url).await?;
            let response = client
                .write_view(WriteViewRequest {
                    repo_id,
                    view: Some(proto_view),
                })
                .await?;
            let view_id_bytes = response.into_inner().view_id;
            Ok(parse_view_id(&view_id_bytes, "WriteViewResponse.view_id")?)
        })
        .await
        .map_err(map_op_store_err)
    }

    async fn read_operation(&self, id: &OperationId) -> OpStoreResult<Operation> {
        if let Some(batcher) = &self.batcher
            && let Some(staged) = batcher.get_staged_operation(id.as_bytes())
        {
            return verified_operation_from_proto(id, staged);
        }

        let server_url = self.server_url.clone();
        let repo_id = self.repo_id.clone();
        let op_id_bytes = id.as_bytes().to_vec();
        let op_id_hex = id.hex();

        let requested_id = id.clone();

        run_on_tokio(async move {
            let mut client = crate::util::connect_op_store_client(server_url).await?;
            let response = match client
                .read_operation(ReadOperationRequest {
                    repo_id,
                    operation_id: op_id_bytes,
                })
                .await
            {
                Ok(r) => r,
                Err(status) if status.code() == tonic::Code::NotFound => {
                    return Err(Box::new(OpStoreError::ObjectNotFound {
                        object_type: "operation".into(),
                        hash: op_id_hex,
                        source: Some(status.into()),
                    })
                        as Box<dyn std::error::Error + Send + Sync>);
                }
                Err(status) => {
                    return Err(Box::new(status) as Box<dyn std::error::Error + Send + Sync>);
                }
            };
            let proto_op = response
                .into_inner()
                .operation
                .ok_or_else(|| "server response should have contained an operation".to_string())?;
            Ok(verified_operation_from_proto(&requested_id, proto_op)?)
        })
        .await
        .map_err(map_op_store_err)
    }

    async fn write_operation(&self, contents: &Operation) -> OpStoreResult<OperationId> {
        let proto_op = operation_to_proto(contents);
        if let Some(batcher) = &self.batcher {
            let op_id = hash_operation(&proto_op).map_err(|e| OpStoreError::Other(e.into()))?;
            batcher.stage_operation(op_id.clone(), proto_op);
            return parse_operation_id(&op_id, "WriteOperation local operation_id");
        }

        let server_url = self.server_url.clone();
        let repo_id = self.repo_id.clone();

        run_on_tokio(async move {
            let mut client = crate::util::connect_op_store_client(server_url).await?;
            let response = client
                .write_operation(WriteOperationRequest {
                    repo_id,
                    operation: Some(proto_op),
                })
                .await?;
            let op_id_bytes = response.into_inner().operation_id;
            Ok(parse_operation_id(
                &op_id_bytes,
                "WriteOperationResponse.operation_id",
            )?)
        })
        .await
        .map_err(map_op_store_err)
    }

    async fn resolve_operation_id_prefix(
        &self,
        prefix: &HexPrefix,
    ) -> OpStoreResult<PrefixResolution<OperationId>> {
        if let Some(batcher) = &self.batcher
            && batcher.has_pending_writes()
        {
            batcher.flush_all().await.map_err(map_op_store_err)?;
        }

        let server_url = self.server_url.clone();
        let repo_id = self.repo_id.clone();
        let hex_prefix = prefix.hex().to_string();
        // A prefix longer than an operation ID, such as a 64-byte ID from jj's default op
        // store, matches no operation.
        if hex_prefix.len() > 2 * jj_server_common::OPERATION_ID_LENGTH {
            return Ok(PrefixResolution::NoMatch);
        }

        run_on_tokio(async move {
            let mut client = crate::util::connect_op_store_client(server_url).await?;
            let response = client
                .resolve_operation_prefix(ResolveOperationPrefixRequest {
                    repo_id,
                    hex_prefix: hex_prefix.clone(),
                })
                .await?
                .into_inner();

            let status = PrefixResolutionStatus::try_from(response.status)
                .unwrap_or(PrefixResolutionStatus::Unspecified);
            match status {
                PrefixResolutionStatus::PrefixResolutionNoMatch => Ok(PrefixResolution::NoMatch),
                PrefixResolutionStatus::PrefixResolutionSingleMatch => {
                    if response.matched_operation_id.len() != jj_server_common::OPERATION_ID_LENGTH {
                        return Err(format!(
                            "server returned invalid matched_operation_id length {}",
                            response.matched_operation_id.len()
                        )
                        .into());
                    }
                    if !hex::encode(&response.matched_operation_id).starts_with(&hex_prefix) {
                        return Err(format!(
                            "ResolveOperationPrefix matched_operation_id {} did not match requested prefix {hex_prefix}",
                            hex::encode(&response.matched_operation_id)
                        )
                        .into());
                    }
                    Ok(PrefixResolution::SingleMatch(OperationId::from_bytes(
                        &response.matched_operation_id,
                    )))
                }
                PrefixResolutionStatus::PrefixResolutionAmbiguousMatch => {
                    Ok(PrefixResolution::AmbiguousMatch)
                }
                PrefixResolutionStatus::Unspecified => {
                    Err("server returned unspecified PrefixResolutionStatus".into())
                }
            }
        })
        .await
        .map_err(jj_lib::op_store::OpStoreError::Other)
    }

    async fn gc(&self, _head_ids: &[OperationId], _keep_newer: SystemTime) -> OpStoreResult<()> {
        Ok(())
    }
}

#[cfg(test)]
mod tests;
