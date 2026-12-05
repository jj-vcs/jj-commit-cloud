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

//! Applying stateless inline workspace changes onto a `MergedTree`, materializing tree diffs
//! as filesystem-safe `ChangeEntry` lists (`Checkout` and `working_copy_changes`), and
//! collecting conflicted paths.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::io::Write as _;
use std::sync::Arc;

use futures::{AsyncReadExt as _, StreamExt as _};
use jj_lib::backend::{
    BackendError, CopyId, FileId, MergedTreeValue, MergedTreeValueExt as _, SymlinkId, TreeValue,
};
use jj_lib::conflicts::{
    ConflictMarkerStyle, ConflictMaterializeOptions, choose_materialized_conflict_marker_len,
    extract_as_single_hunk, materialize_merge_result, resolve_file_executable, update_from_content,
};
use jj_lib::matchers::EverythingMatcher;
use jj_lib::merge::Merge;
use jj_lib::merged_tree::MergedTree;
use jj_lib::merged_tree_builder::MergedTreeBuilder;
use jj_lib::object_id::ObjectId as _;
use jj_lib::repo_path::{RepoPath, RepoPathBuf};
use jj_lib::store::Store as JjStore;
use jj_server_common::v1::{ChangeEntry, ChangeKind};

use crate::jj_lib_adapters::ServerBackend;
use crate::store::CompositeStore;

/// Maximum number of `ChangeEntry` records materialized by a single `diff_trees_to_changes` call.
pub(crate) const MAX_DIFF_CHANGE_ENTRIES: usize = 100_000;

/// Maximum combined uncompressed bytes read across all sides of a single file conflict before
/// materialization fails fast with `RESOURCE_EXHAUSTED`.
const MAX_CONFLICT_INPUT_BYTES: u64 = jj_server_common::MAX_GRPC_MESSAGE_BYTES as u64;

/// Maximum cumulative bytes (replicated incoming file bytes across simplified conflict terms plus
/// existing conflict-side blobs) scanned for conflict markers across all conflicted paths in a
/// single `apply_inline_changes_to_tree` call (16 MiB). Once exceeded, remaining conflicted paths
/// fall back to plain file replacement.
pub(crate) const MAX_CONFLICT_SCAN_TOTAL_BYTES: u64 = 16 * 1024 * 1024;

/// Maximum number of simplified conflict terms (17 sides = 33 terms) scanned for conflict markers
/// in `apply_inline_changes_to_tree`. Higher-arity conflicts fall back to plain file replacement
/// before fetching blob sizes or reading conflict-side blobs.
pub(crate) const MAX_CONFLICT_SCAN_TERMS: usize = 33;

/// Returns whether `MergedTreeValueExt::with_new_file_ids` can apply `new_file_ids` to
/// `old_val` without panicking. Since jj-lib 0.48, `to_file_id_merge` accepts conflicts whose
/// non-file terms cancel out and maps those terms to `None`; `update_from_content` may then write
/// a side's new content into such a term, which `with_new_file_ids` rejects ("incompatible
/// update"). Callers fall back to a plain file write in that case.
fn file_ids_fit_terms(old_val: &MergedTreeValue, new_file_ids: &Merge<Option<FileId>>) -> bool {
    old_val.num_sides() == new_file_ids.num_sides()
        && old_val
            .iter()
            .zip(new_file_ids.iter())
            .all(|(old, new)| match (old, new) {
                (None, _) | (Some(TreeValue::File { .. }), Some(_)) => true,
                (Some(TreeValue::File { .. }), None) | (Some(_), Some(_)) => false,
                (Some(_), None) => true,
            })
}

/// Classification of a validated, persisted inline working-copy change.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum InlineChangeKind {
    File,
    Executable,
    Symlink,
    Delete,
}

/// A validated inline change whose content (if any) is already persisted in `CompositeStore`.
#[derive(Clone, Debug)]
pub(crate) struct PreparedInlineChange {
    pub path: RepoPathBuf,
    pub kind: InlineChangeKind,
    pub object_id: Option<Vec<u8>>,
    pub size_bytes: u64,
}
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

/// Applies `changes` onto `base_tree`, writing any new trees, and returns the resulting tree.
/// File and symlink objects must already be persisted in `composite`.
pub(crate) async fn apply_inline_changes_to_tree(
    composite: &CompositeStore,
    project_id: &str,
    store: &Arc<JjStore>,
    base_tree: &MergedTree,
    changes: &[PreparedInlineChange],
) -> Result<MergedTree, tonic::Status> {
    if changes.is_empty() {
        return Ok(base_tree.clone());
    }

    let mut overrides: BTreeMap<RepoPathBuf, MergedTreeValue> = BTreeMap::new();
    let mut conflict_scan_bytes: u64 = 0;

    for change in changes {
        let repo_path = &change.path;
        // Drop any earlier overrides in this batch strictly underneath `repo_path`
        // (directory replaced by a file, symlink, or deletion). `MergedTreeBuilder`
        // replaces base-tree subtrees directly without walking them.
        let under: Vec<RepoPathBuf> = overrides
            .range::<RepoPath, _>((
                std::ops::Bound::Excluded(repo_path.as_ref()),
                std::ops::Bound::Unbounded,
            ))
            .take_while(|(k, _)| k.starts_with(repo_path))
            .map(|(k, _)| k.clone())
            .collect();
        for k in under {
            overrides.remove(&k);
        }

        let oid = match change.kind {
            InlineChangeKind::Delete => {
                overrides.insert(repo_path.clone(), Merge::absent());
                continue;
            }
            _ => change.object_id.as_ref().ok_or_else(|| {
                tonic::Status::internal(format!(
                    "inline change for {:?} is missing its object ID",
                    repo_path.as_internal_file_string()
                ))
            })?,
        };

        // Flip any strict ancestor already present in `overrides` to `Merge::absent()`
        // so this descendant replaces an earlier non-tree override in the same batch,
        // and track whether a strict ancestor was cleared so we do not merge against a
        // deleted base-tree conflict below it. Base-tree file/dir transitions are
        // handled by `MergedTreeBuilder` without wiping sibling files under conflicts.
        let mut ancestor_cleared = false;
        let mut cur = repo_path.parent();
        while let Some(anc) = cur {
            if anc.is_root() {
                break;
            }
            if let Some(prev) = overrides.get_mut(anc) {
                if !prev.is_absent() {
                    *prev = Merge::absent();
                }
                ancestor_cleared = true;
            }
            cur = anc.parent();
        }

        let new_val = match change.kind {
            InlineChangeKind::Symlink => {
                Merge::normal(TreeValue::Symlink(SymlinkId::from_bytes(oid)))
            }
            InlineChangeKind::File | InlineChangeKind::Executable => {
                let executable = matches!(change.kind, InlineChangeKind::Executable);
                let plain = || {
                    Merge::normal(TreeValue::File {
                        id: FileId::from_bytes(oid),
                        executable,
                        copy_id: CopyId::placeholder(),
                    })
                };
                if ancestor_cleared
                    || !base_tree.has_conflict()
                    || change.size_bytes > super::MAX_INLINE_FILE_BYTES as u64
                    || conflict_scan_bytes.saturating_add(change.size_bytes)
                        > MAX_CONFLICT_SCAN_TOTAL_BYTES
                {
                    plain()
                } else {
                    let old_val = base_tree.path_value(repo_path).await.map_err(backend_err)?;
                    match old_val.to_file_id_merge() {
                        // Writing a small file with conflict markers over a conflicted file keeps
                        // the conflict algebraic: unchanged sides stay, edited hunks resolve. Guard
                        // arity, per-side blob size, and cumulative scan/output bytes via metadata
                        // before reading any conflict-side blobs so large or high-arity conflicts
                        // cannot amplify RAM or storage writes.
                        Some(file_ids) if !old_val.is_resolved() => {
                            let simplified_file_ids = file_ids.simplify();
                            let term_count = simplified_file_ids.iter().len();
                            let replicated_input_bytes = change
                                .size_bytes
                                .saturating_mul(u64::try_from(term_count).unwrap_or(u64::MAX));
                            if term_count > MAX_CONFLICT_SCAN_TERMS
                                || conflict_scan_bytes.saturating_add(replicated_input_bytes)
                                    > MAX_CONFLICT_SCAN_TOTAL_BYTES
                            {
                                plain()
                            } else {
                                let mut unique_side_ids: Vec<Vec<u8>> = Vec::new();
                                let mut seen_side_ids: HashSet<&[u8]> = HashSet::new();
                                for fid in simplified_file_ids.iter().flatten() {
                                    if seen_side_ids.insert(fid.as_bytes()) {
                                        unique_side_ids.push(fid.as_bytes().to_vec());
                                    }
                                }
                                let side_sizes = if unique_side_ids.is_empty() {
                                    HashMap::new()
                                } else {
                                    composite
                                        .get_blob_sizes_batch(project_id, &unique_side_ids)
                                        .await
                                        .map_err(tonic::Status::from)?
                                };
                                let mut path_scan_bytes = replicated_input_bytes;
                                let mut side_too_large = false;
                                for fid in simplified_file_ids.iter().flatten() {
                                    let size =
                                        side_sizes.get(fid.as_bytes()).copied().ok_or_else(|| {
                                            tonic::Status::internal(format!(
                                                "conflict side blob {} for {:?} missing from metadata store",
                                                fid.hex(),
                                                repo_path.as_internal_file_string()
                                            ))
                                        })?;
                                    if size > super::MAX_INLINE_FILE_BYTES as u64 {
                                        side_too_large = true;
                                    }
                                    path_scan_bytes = path_scan_bytes.saturating_add(size);
                                }
                                let next_scan_bytes =
                                    conflict_scan_bytes.saturating_add(path_scan_bytes);
                                if side_too_large || next_scan_bytes > MAX_CONFLICT_SCAN_TOTAL_BYTES
                                {
                                    plain()
                                } else {
                                    conflict_scan_bytes = next_scan_bytes;
                                    let old_contents = extract_as_single_hunk(
                                        &simplified_file_ids,
                                        store,
                                        repo_path,
                                    )
                                    .await
                                    .map_err(backend_err)?;
                                    let marker_len =
                                        choose_materialized_conflict_marker_len(&old_contents);
                                    drop(old_contents);
                                    let raw = composite
                                        .get_file_range(
                                            project_id,
                                            oid,
                                            0,
                                            Some(super::MAX_INLINE_FILE_BYTES as u64),
                                        )
                                        .await?;
                                    let updated = update_from_content(
                                        &file_ids, store, repo_path, &raw, marker_len,
                                    )
                                    .await
                                    .map_err(backend_err)?;
                                    match updated.into_resolved() {
                                        Ok(Some(id)) => Merge::normal(TreeValue::File {
                                            id,
                                            executable,
                                            copy_id: CopyId::placeholder(),
                                        }),
                                        Ok(None) => Merge::absent(),
                                        Err(new_file_ids)
                                            if new_file_ids.num_sides() == old_val.num_sides()
                                                && new_file_ids.num_sides()
                                                    == base_tree.tree_ids().num_sides()
                                                && file_ids_fit_terms(&old_val, &new_file_ids) =>
                                        {
                                            if new_file_ids == file_ids {
                                                old_val
                                            } else {
                                                old_val.with_new_file_ids(&new_file_ids)
                                            }
                                        }
                                        Err(_) => plain(),
                                    }
                                }
                            }
                        }
                        _ => plain(),
                    }
                }
            }
            InlineChangeKind::Delete => unreachable!("handled above"),
        };
        overrides.insert(repo_path.clone(), new_val);
    }

    let mut builder = MergedTreeBuilder::new(base_tree.clone());
    for (path, val) in overrides {
        builder
            .set_or_remove_merge(path, val)
            .map_err(|e| tonic::Status::internal(format!("snapshot tree override: {e}")))?;
    }
    builder.write_tree().await.map_err(backend_err)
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
            file_id: Vec::new(),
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
                            (conflict.to_file_id_merge(), conflict.to_executable_merge())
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
