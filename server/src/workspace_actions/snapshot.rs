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

//! Materializing tree diffs as filesystem-safe `ChangeEntry` lists (`Checkout` and
//! `working_copy_changes`) and collecting conflicted paths.

use std::collections::{BTreeSet, HashSet};
use std::io::Write as _;
use std::sync::Arc;

use futures::{AsyncReadExt as _, StreamExt as _};
use jj_lib::backend::{BackendError, FileId, MergedTreeValueExt as _, TreeValue};
use jj_lib::conflicts::{
    ConflictMarkerStyle, ConflictMaterializeOptions, materialize_merge_result,
    resolve_file_executable,
};
use jj_lib::matchers::EverythingMatcher;
use jj_lib::merge::Merge;
use jj_lib::merged_tree::MergedTree;
use jj_lib::repo_path::RepoPath;
use jj_lib::store::Store as JjStore;
use jj_server_common::v1::{ChangeEntry, ChangeKind};

use crate::jj_lib_adapters::ServerBackend;

/// Maximum number of `ChangeEntry` records materialized by a single `diff_trees_to_changes` call.
pub(crate) const MAX_DIFF_CHANGE_ENTRIES: usize = 100_000;

/// Maximum combined uncompressed bytes read across all sides of a single file conflict before
/// materialization fails fast with `RESOURCE_EXHAUSTED`.
const MAX_CONFLICT_INPUT_BYTES: u64 = jj_server_common::MAX_GRPC_MESSAGE_BYTES as u64;

fn backend_err(err: BackendError) -> tonic::Status {
    super::engine::backend_status("jj tree backend error", err)
}

fn diff_size_exceeded(max_bytes: usize) -> tonic::Status {
    tonic::Status::resource_exhausted(format!(
        "tree diff payload exceeded maximum size of {max_bytes} bytes"
    ))
}

fn charge_diff_bytes(
    total_bytes: &mut usize,
    add: usize,
    max_bytes: usize,
) -> Result<(), tonic::Status> {
    let next = total_bytes.saturating_add(add);
    if next > max_bytes {
        return Err(diff_size_exceeded(max_bytes));
    }
    *total_bytes = next;
    Ok(())
}

/// Bounded in-memory `std::io::Write` sink used with `jj_lib::conflicts::materialize_merge_result`
/// so conflict expansion cannot exceed `limit` bytes in RAM.
pub(crate) struct BoundedVecWriter {
    pub buf: Vec<u8>,
    limit: usize,
    pub exceeded: bool,
}

impl BoundedVecWriter {
    pub(crate) fn new(limit: usize) -> Self {
        Self {
            buf: Vec::new(),
            limit,
            exceeded: false,
        }
    }
}

impl std::io::Write for BoundedVecWriter {
    fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
        if self.buf.len().saturating_add(data.len()) > self.limit {
            self.exceeded = true;
            return Err(std::io::Error::new(
                std::io::ErrorKind::WriteZero,
                "bounded buffer write exceeded byte limit",
            ));
        }
        self.buf.extend_from_slice(data);
        Ok(data.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Reads at most `limit` bytes from `id` via streaming `AsyncRead`. Returns `Ok(None)` without
/// buffering the rest of the blob if the stream yields more than `limit` bytes.
pub(crate) async fn read_file_bounded(
    store: &JjStore,
    path: &RepoPath,
    id: &FileId,
    limit: usize,
) -> Result<Option<Vec<u8>>, tonic::Status> {
    let reader = match store.read_file(path, id).await {
        Ok(reader) => reader,
        Err(BackendError::ReadAccessDenied { source, .. }) => {
            return Err(tonic::Status::permission_denied(format!(
                "access denied reading {}: {source}",
                path.as_internal_file_string()
            )));
        }
        Err(err) => return Err(backend_err(err)),
    };
    let read_limit = u64::try_from(limit).unwrap_or(u64::MAX).saturating_add(1);
    let mut content = Vec::new();
    reader
        .take(read_limit)
        .read_to_end(&mut content)
        .await
        .map_err(|err| {
            backend_err(BackendError::ReadFile {
                path: path.to_owned(),
                id: id.clone(),
                source: err.into(),
            })
        })?;
    if content.len() > limit {
        return Ok(None);
    }
    Ok(Some(content))
}

/// Computes the `ChangeEntry` list that transforms `from_tree` into `to_tree` on a filesystem:
/// deletes first (deepest paths first) so file/directory replacements never collide, then
/// writes sorted by path. Conflicted files materialize with conflict markers. Fails fast with
/// `RESOURCE_EXHAUSTED` once total materialized bytes exceed `max_bytes` or emitted entries
/// exceed `max_entries`, checking blob sizes before reading so oversized blobs are never buffered.
pub(crate) async fn diff_trees_to_changes(
    store: &Arc<JjStore>,
    from_tree: &MergedTree,
    to_tree: &MergedTree,
    max_bytes: usize,
    max_entries: usize,
) -> Result<Vec<ChangeEntry>, tonic::Status> {
    if from_tree.tree_ids_and_labels() == to_tree.tree_ids_and_labels() {
        return Ok(Vec::new());
    }
    let server_backend = store.backend_impl::<ServerBackend>();
    let materialize_opts = ConflictMaterializeOptions {
        marker_style: ConflictMarkerStyle::Diff,
        marker_len: None,
        merge: store.merge_options().clone(),
    };
    let entry = |path: String, kind: ChangeKind, content: Vec<u8>, target: String, exec: bool| {
        ChangeEntry {
            path,
            kind: kind as i32,
            content,
            symlink_target: target,
            executable: exec,
            seq: 0,
        }
    };

    let mut deletes = Vec::new();
    let mut writes = Vec::new();
    let mut total_bytes = 0usize;
    let mut total_entries = 0usize;
    let mut stream = from_tree.diff_for_file_system(to_tree, &EverythingMatcher);
    while let Some(diff_entry) = stream.next().await {
        let path_str = diff_entry.path.as_internal_file_string().to_string();
        let values = diff_entry.values.map_err(backend_err)?;
        match values.after.into_resolved() {
            Ok(Some(TreeValue::GitSubmodule(_) | TreeValue::Tree(_))) => continue,
            resolved_or_conflict => {
                total_entries += 1;
                if total_entries > max_entries {
                    return Err(tonic::Status::resource_exhausted(format!(
                        "tree diff exceeded maximum entry count of {max_entries}"
                    )));
                }
                charge_diff_bytes(&mut total_bytes, path_str.len(), max_bytes)?;
                let remaining = max_bytes.saturating_sub(total_bytes);
                match resolved_or_conflict {
                    Ok(None) => {
                        deletes.push(entry(
                            path_str,
                            ChangeKind::Delete,
                            Vec::new(),
                            String::new(),
                            false,
                        ));
                    }
                    Ok(Some(TreeValue::File { id, executable, .. })) => {
                        if let Some(sb) = server_backend {
                            let sizes = sb
                                .get_file_sizes(std::slice::from_ref(&id))
                                .await
                                .map_err(backend_err)?;
                            if sizes.get(&id).is_some_and(|&sz| sz > remaining as u64) {
                                return Err(diff_size_exceeded(max_bytes));
                            }
                        }
                        let Some(content) =
                            read_file_bounded(store, &diff_entry.path, &id, remaining).await?
                        else {
                            return Err(diff_size_exceeded(max_bytes));
                        };
                        charge_diff_bytes(&mut total_bytes, content.len(), max_bytes)?;
                        let kind = if executable {
                            ChangeKind::Executable
                        } else {
                            ChangeKind::File
                        };
                        writes.push(entry(path_str, kind, content, String::new(), executable));
                    }
                    Ok(Some(TreeValue::Symlink(id))) => {
                        let target = match store.read_symlink(&diff_entry.path, &id).await {
                            Ok(t) => t,
                            Err(BackendError::ReadAccessDenied { source, .. }) => {
                                return Err(tonic::Status::permission_denied(format!(
                                    "access denied reading {path_str}: {source}"
                                )));
                            }
                            Err(err) => return Err(backend_err(err)),
                        };
                        charge_diff_bytes(&mut total_bytes, target.len(), max_bytes)?;
                        writes.push(entry(
                            path_str,
                            ChangeKind::Symlink,
                            Vec::new(),
                            target,
                            false,
                        ));
                    }
                    Err(conflict) => {
                        if let (Some(unsimplified_ids), Some(executable_bits)) =
                            (conflict.to_file_merge(), conflict.to_executable_merge())
                        {
                            let (labels, ids) = to_tree.labels().simplify_with(&unsimplified_ids);
                            let max_conflict_input = (remaining as u64)
                                .saturating_mul(3)
                                .min(MAX_CONFLICT_INPUT_BYTES);
                            if let Some(sb) = server_backend {
                                let mut seen = HashSet::new();
                                let unique_ids: Vec<FileId> = ids
                                    .iter()
                                    .flatten()
                                    .filter(|id| seen.insert((*id).clone()))
                                    .cloned()
                                    .collect();
                                let sizes =
                                    sb.get_file_sizes(&unique_ids).await.map_err(backend_err)?;
                                let mut sum_side_bytes = 0u64;
                                for fid in ids.iter().flatten() {
                                    if let Some(&sz) = sizes.get(fid) {
                                        if sz > remaining as u64 {
                                            return Err(diff_size_exceeded(max_bytes));
                                        }
                                        sum_side_bytes = sum_side_bytes.saturating_add(sz);
                                        if sum_side_bytes > max_conflict_input {
                                            return Err(diff_size_exceeded(max_bytes));
                                        }
                                    }
                                }
                            }
                            let mut read_so_far = 0u64;
                            let mut side_contents = Vec::with_capacity(ids.as_slice().len());
                            for term in ids.as_slice() {
                                match term {
                                    Some(fid) => {
                                        let rem_conflict =
                                            max_conflict_input.saturating_sub(read_so_far);
                                        let side_limit =
                                            usize::try_from(rem_conflict.min(remaining as u64))
                                                .unwrap_or(remaining);
                                        let Some(bytes) = read_file_bounded(
                                            store,
                                            &diff_entry.path,
                                            fid,
                                            side_limit,
                                        )
                                        .await?
                                        else {
                                            return Err(diff_size_exceeded(max_bytes));
                                        };
                                        read_so_far =
                                            read_so_far.saturating_add(bytes.len() as u64);
                                        side_contents.push(bytes);
                                    }
                                    None => side_contents.push(Vec::new()),
                                }
                            }
                            let contents = Merge::from_vec(side_contents);
                            let mut writer = BoundedVecWriter::new(remaining);
                            match materialize_merge_result(
                                &contents,
                                &labels,
                                &mut writer,
                                &materialize_opts,
                            ) {
                                Ok(()) => {
                                    let _ = writer.flush();
                                }
                                Err(_) if writer.exceeded => {
                                    return Err(diff_size_exceeded(max_bytes));
                                }
                                Err(err) => {
                                    return Err(super::engine::backend_status(
                                        "materialize file conflict",
                                        err,
                                    ));
                                }
                            }
                            let content = writer.buf;
                            charge_diff_bytes(&mut total_bytes, content.len(), max_bytes)?;
                            let executable =
                                resolve_file_executable(&executable_bits).unwrap_or(false);
                            let kind = if executable {
                                ChangeKind::Executable
                            } else {
                                ChangeKind::File
                            };
                            writes.push(entry(path_str, kind, content, String::new(), executable));
                        } else {
                            let content = conflict.describe(to_tree.labels()).into_bytes();
                            charge_diff_bytes(&mut total_bytes, content.len(), max_bytes)?;
                            writes.push(entry(
                                path_str,
                                ChangeKind::File,
                                content,
                                String::new(),
                                false,
                            ));
                        }
                    }
                    Ok(Some(TreeValue::GitSubmodule(_) | TreeValue::Tree(_))) => {
                        unreachable!("handled above")
                    }
                }
            }
        }
    }

    deletes.sort_by(|a, b| {
        let depth_a = a.path.bytes().filter(|&c| c == b'/').count();
        let depth_b = b.path.bytes().filter(|&c| c == b'/').count();
        depth_b.cmp(&depth_a).then_with(|| a.path.cmp(&b.path))
    });
    writes.sort_by(|a, b| a.path.cmp(&b.path));
    deletes.extend(writes);
    Ok(deletes)
}

/// Collects repository-relative paths with unresolved conflicts in `tree`.
pub(crate) async fn collect_conflicted_paths(
    tree: &MergedTree,
) -> Result<BTreeSet<String>, tonic::Status> {
    let mut paths = BTreeSet::new();
    if !tree.has_conflict() {
        return Ok(paths);
    }
    let mut conflicts = tree.conflicts();
    while let Some((path, res)) = conflicts.next().await {
        res.map_err(backend_err)?;
        paths.insert(path.as_internal_file_string().to_string());
    }
    Ok(paths)
}
