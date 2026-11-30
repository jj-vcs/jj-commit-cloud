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

//! Snapshotting pending workspace changes into a `MergedTree` and materializing tree diffs as
//! filesystem-safe `ChangeEntry` lists (`Checkout` and `working_copy_changes`).

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use cc_common::cloudjj_v1::{ChangeEntry, ChangeKind};
use futures::StreamExt as _;
use jj_lib::backend::{
    BackendError, CopyId, FileId, MergedTreeValue, MergedTreeValueExt as _, SymlinkId, TreeValue,
};
use jj_lib::conflicts::{
    ConflictMarkerStyle, ConflictMaterializeOptions, MIN_CONFLICT_MARKER_LEN,
    MaterializedTreeValue, materialize_merge_result_to_bytes, materialize_tree_value,
    update_from_content,
};
use jj_lib::matchers::{EverythingMatcher, PrefixMatcher};
use jj_lib::merge::Merge;
use jj_lib::merged_tree::MergedTree;
use jj_lib::merged_tree_builder::MergedTreeBuilder;
use jj_lib::repo_path::RepoPathBuf;
use jj_lib::store::Store as JjStore;

use super::pending::{PendingChange, PendingKind};
use super::revset_eval::parse_safe_repo_path;
use crate::store::CompositeStore;

fn backend_err(err: BackendError) -> tonic::Status {
    tonic::Status::internal(format!("jj tree backend error: {err}"))
}

/// Applies `pending` changes (in sequence order) onto `base_tree`, writing any new trees, and
/// returns the resulting tree. File content was already written by `WriteChanges`.
pub(crate) async fn apply_pending_changes_to_tree(
    composite: &CompositeStore,
    project_id: &str,
    store: &Arc<JjStore>,
    base_tree: &MergedTree,
    pending: &[PendingChange],
) -> Result<MergedTree, tonic::Status> {
    if pending.is_empty() {
        return Ok(base_tree.clone());
    }
    let mut ordered: Vec<&PendingChange> = pending.iter().collect();
    ordered.sort_by_key(|c| c.seq);

    let mut overrides: BTreeMap<RepoPathBuf, MergedTreeValue> = BTreeMap::new();

    for change in ordered {
        let repo_path = parse_safe_repo_path(&change.path)?;
        // Clear base-tree entries strictly underneath `repo_path` (directory replaced by a
        // file, symlink, or deletion).
        let prefix_matcher = PrefixMatcher::new([&repo_path]);
        let mut entries = base_tree.entries_matching(&prefix_matcher);
        while let Some((existing_path, entry_res)) = entries.next().await {
            entry_res.map_err(backend_err)?;
            if existing_path != repo_path {
                overrides.insert(existing_path, Merge::absent());
            }
        }
        let under: Vec<RepoPathBuf> = overrides
            .keys()
            .filter(|k| **k != repo_path && k.starts_with(&repo_path))
            .cloned()
            .collect();
        for k in under {
            overrides.insert(k, Merge::absent());
        }

        let oid = match change.kind {
            PendingKind::Delete => {
                overrides.insert(repo_path, Merge::absent());
                continue;
            }
            _ => change.object_id.as_ref().ok_or_else(|| {
                tonic::Status::internal(format!(
                    "pending change for {:?} is missing its object ID",
                    change.path
                ))
            })?,
        };

        // Clear any strict ancestor that is a file or symlink (file replaced by a directory).
        let mut cur = repo_path.parent();
        while let Some(anc) = cur {
            if anc.is_root() {
                break;
            }
            let anc_buf = anc.to_owned();
            let base_val = base_tree.path_value(&anc_buf).await.map_err(backend_err)?;
            if (!base_val.is_absent() && !base_val.is_tree())
                || overrides
                    .get(&anc_buf)
                    .is_some_and(|prev| !prev.is_absent())
            {
                overrides.insert(anc_buf, Merge::absent());
            }
            cur = anc.parent();
        }

        let new_val = match change.kind {
            PendingKind::Symlink => Merge::normal(TreeValue::Symlink(SymlinkId::from_bytes(oid))),
            PendingKind::File | PendingKind::Executable => {
                let executable = matches!(change.kind, PendingKind::Executable);
                let plain = || {
                    Merge::normal(TreeValue::File {
                        id: FileId::from_bytes(oid),
                        executable,
                        copy_id: CopyId::placeholder(),
                    })
                };
                let old_val = base_tree
                    .path_value(&repo_path)
                    .await
                    .map_err(backend_err)?;
                match old_val.to_file_merge() {
                    // Writing a file with conflict markers over a conflicted file keeps the
                    // conflict algebraic: unchanged sides stay, edited hunks resolve.
                    Some(file_ids) if !old_val.is_resolved() => {
                        let raw = composite.get_file_range(project_id, oid, 0, None).await?;
                        let updated = update_from_content(
                            &file_ids,
                            store,
                            &repo_path,
                            &raw,
                            MIN_CONFLICT_MARKER_LEN,
                        )
                        .await
                        .map_err(backend_err)?;
                        // A conflict whose arity no longer matches the base tree cannot be
                        // stored as a per-path override; keep the bytes (markers included).
                        if updated.is_resolved()
                            || updated.num_sides() == base_tree.tree_ids().num_sides()
                        {
                            updated.map(|fid| {
                                fid.clone().map(|id| TreeValue::File {
                                    id,
                                    executable,
                                    copy_id: CopyId::placeholder(),
                                })
                            })
                        } else {
                            plain()
                        }
                    }
                    _ => plain(),
                }
            }
            PendingKind::Delete => unreachable!("handled above"),
        };
        overrides.insert(repo_path, new_val);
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
/// writes sorted by path. Conflicted files materialize with conflict markers.
pub(crate) async fn diff_trees_to_changes(
    store: &Arc<JjStore>,
    from_tree: &MergedTree,
    to_tree: &MergedTree,
) -> Result<Vec<ChangeEntry>, tonic::Status> {
    if from_tree.tree_ids_and_labels() == to_tree.tree_ids_and_labels() {
        return Ok(Vec::new());
    }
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
    let mut stream = from_tree.diff_for_file_system(to_tree, &EverythingMatcher);
    while let Some(diff_entry) = stream.next().await {
        let path_str = diff_entry.path.as_internal_file_string().to_string();
        let values = diff_entry.values.map_err(backend_err)?;
        let mat = materialize_tree_value(store, &diff_entry.path, values.after, to_tree.labels())
            .await
            .map_err(backend_err)?;
        match mat {
            MaterializedTreeValue::Absent => {
                deletes.push(entry(
                    path_str,
                    ChangeKind::Delete,
                    Vec::new(),
                    String::new(),
                    false,
                ));
            }
            MaterializedTreeValue::File(mut file) => {
                let content = file.read_all(&diff_entry.path).await.map_err(backend_err)?;
                let kind = if file.executable {
                    ChangeKind::Executable
                } else {
                    ChangeKind::File
                };
                writes.push(entry(
                    path_str,
                    kind,
                    content,
                    String::new(),
                    file.executable,
                ));
            }
            MaterializedTreeValue::Symlink { target, .. } => {
                writes.push(entry(
                    path_str,
                    ChangeKind::Symlink,
                    Vec::new(),
                    target,
                    false,
                ));
            }
            MaterializedTreeValue::FileConflict(fc) => {
                let bytes =
                    materialize_merge_result_to_bytes(&fc.contents, &fc.labels, &materialize_opts);
                let executable = fc.executable.unwrap_or(false);
                let kind = if executable {
                    ChangeKind::Executable
                } else {
                    ChangeKind::File
                };
                writes.push(entry(
                    path_str,
                    kind,
                    Vec::from(bytes),
                    String::new(),
                    executable,
                ));
            }
            MaterializedTreeValue::OtherConflict { id, labels } => {
                writes.push(entry(
                    path_str,
                    ChangeKind::File,
                    id.describe(&labels).into_bytes(),
                    String::new(),
                    false,
                ));
            }
            MaterializedTreeValue::AccessDenied(err) => {
                return Err(tonic::Status::permission_denied(format!(
                    "access denied reading {path_str}: {err}"
                )));
            }
            MaterializedTreeValue::GitSubmodule(_) | MaterializedTreeValue::Tree(_) => {}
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
