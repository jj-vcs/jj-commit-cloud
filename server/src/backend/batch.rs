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

//! Batched `WriteFiles` and `BatchWrite` handlers for [`super::JjServerBackendService`].
//!
//! # Authority and Crash-Safety Ordering
//! Validates authorization, quarantine state, repository-to-project binding, limits, paths,
//! digests, and in-batch DAG acyclicity before mutating storage. Persists stages strictly
//! bottom-up (files and symlinks, then trees in leaf-first topological waves, then commits in
//! parent-first topological waves, then an optional atomic `PublishOperation`).
//!
//! # Concurrency and Merge Invariants
//! Deduplicates identical objects within each request before persisting with bounded
//! concurrency (`BATCH_WRITE_CONCURRENCY`), keeping every object write idempotent and
//! ensuring `PublishOperation` never runs if any earlier stage fails.

use std::collections::{HashMap, HashSet};

use bytes::Bytes;
use futures::stream::{self, StreamExt as _, TryStreamExt as _};
use jj_server_common::backend::*;
use jj_server_common::op_store::{Operation, PublishOperationResponse, View};
use tonic::{Request, Response, Status};

use super::{
    JjServerBackendService, validate_digest_len, validate_identifier, validate_optional_path,
};
use crate::hash_utils::{
    compute_git_tree_hash, hash_operation, hash_view, try_compute_git_blob_hash,
};
use crate::op_store::{validate_operation, validate_view};

const BATCH_WRITE_CONCURRENCY: usize = 16;

struct PreparedFile {
    file_id: Vec<u8>,
    content: Bytes,
}

struct PreparedSymlink {
    symlink_id: Vec<u8>,
    target: String,
}

struct PreparedTree {
    tree_id: Vec<u8>,
    entries: Vec<TreeEntry>,
}

struct PreparedPublish {
    repo_id: String,
    view_id: Vec<u8>,
    view: View,
    op_id: Vec<u8>,
    operation: Operation,
    old_op_head_ids: Vec<Vec<u8>>,
}

fn prepare_files(
    files: Vec<WriteFileItem>,
    max_files: usize,
    max_blob_size_bytes: Option<u64>,
    total_inline_bytes: &mut usize,
) -> Result<(Vec<Vec<u8>>, Vec<PreparedFile>), Status> {
    if files.len() > max_files {
        return Err(Status::invalid_argument(format!(
            "batch contains {} files, exceeding maximum of {max_files}",
            files.len(),
        )));
    }

    let mut response_ids = Vec::with_capacity(files.len());
    let mut seen: HashSet<Vec<u8>> = HashSet::with_capacity(files.len());
    let mut unique = Vec::with_capacity(files.len());

    for item in files {
        validate_optional_path(&item.path)?;
        if let Some(max_blob_bytes) = max_blob_size_bytes
            && (item.content.len() as u64) > max_blob_bytes
        {
            return Err(Status::resource_exhausted(format!(
                "batch file payload of {} bytes exceeds maximum allowed blob size of {max_blob_bytes} bytes",
                item.content.len()
            )));
        }
        *total_inline_bytes = total_inline_bytes.saturating_add(item.content.len());
        if *total_inline_bytes > jj_server_common::MAX_BATCH_FILE_BYTES {
            return Err(Status::resource_exhausted(format!(
                "batch inline file payload exceeds maximum of {} bytes",
                jj_server_common::MAX_BATCH_FILE_BYTES
            )));
        }
        let file_id = try_compute_git_blob_hash(&item.content).map_err(Status::invalid_argument)?;
        if let Some(expected) = &item.expected_file_id {
            validate_digest_len(
                expected,
                jj_server_common::FILE_ID_LENGTH,
                "expected_file_id",
            )?;
            if expected.as_slice() != file_id.as_slice() {
                return Err(Status::invalid_argument(format!(
                    "expected_file_id {} does not match computed digest {}",
                    hex::encode(expected),
                    hex::encode(&file_id)
                )));
            }
        }
        response_ids.push(file_id.clone());
        if seen.insert(file_id.clone()) {
            unique.push(PreparedFile {
                file_id,
                content: Bytes::from(item.content),
            });
        }
    }

    Ok((response_ids, unique))
}

fn prepare_symlinks(
    symlinks: Vec<BatchSymlinkItem>,
    total_inline_bytes: &mut usize,
) -> Result<(Vec<Vec<u8>>, Vec<PreparedSymlink>), Status> {
    let mut response_ids = Vec::with_capacity(symlinks.len());
    let mut seen: HashSet<Vec<u8>> = HashSet::with_capacity(symlinks.len());
    let mut unique = Vec::with_capacity(symlinks.len());

    for item in symlinks {
        validate_optional_path(&item.path)?;
        *total_inline_bytes = total_inline_bytes.saturating_add(item.target.len());
        if *total_inline_bytes > jj_server_common::MAX_BATCH_FILE_BYTES {
            return Err(Status::resource_exhausted(format!(
                "batch inline file and symlink payload exceeds maximum of {} bytes",
                jj_server_common::MAX_BATCH_FILE_BYTES
            )));
        }
        if item.target.as_bytes().contains(&0) {
            return Err(Status::invalid_argument(
                "symlink target must not contain NUL bytes",
            ));
        }
        let symlink_id =
            try_compute_git_blob_hash(item.target.as_bytes()).map_err(Status::invalid_argument)?;
        if let Some(expected) = &item.expected_symlink_id {
            validate_digest_len(
                expected,
                jj_server_common::SYMLINK_ID_LENGTH,
                "expected_symlink_id",
            )?;
            if expected.as_slice() != symlink_id.as_slice() {
                return Err(Status::invalid_argument(format!(
                    "expected_symlink_id {} does not match computed digest {}",
                    hex::encode(expected),
                    hex::encode(&symlink_id)
                )));
            }
        }
        response_ids.push(symlink_id.clone());
        if seen.insert(symlink_id.clone()) {
            unique.push(PreparedSymlink {
                symlink_id,
                target: item.target,
            });
        }
    }

    Ok((response_ids, unique))
}

fn prepare_trees(trees: Vec<BatchTreeItem>) -> Result<(Vec<Vec<u8>>, Vec<PreparedTree>), Status> {
    let mut response_ids = Vec::with_capacity(trees.len());
    let mut seen: HashSet<Vec<u8>> = HashSet::with_capacity(trees.len());
    let mut unique = Vec::with_capacity(trees.len());

    for item in trees {
        validate_optional_path(&item.path)?;
        let tree_id = compute_git_tree_hash(&item.entries).map_err(Status::invalid_argument)?;
        if let Some(expected) = &item.expected_tree_id {
            validate_digest_len(
                expected,
                jj_server_common::TREE_ID_LENGTH,
                "expected_tree_id",
            )?;
            if expected.as_slice() != tree_id.as_slice() {
                return Err(Status::invalid_argument(format!(
                    "expected_tree_id {} does not match computed digest {}",
                    hex::encode(expected),
                    hex::encode(&tree_id)
                )));
            }
        }
        response_ids.push(tree_id.clone());
        if seen.insert(tree_id.clone()) {
            unique.push(PreparedTree {
                tree_id,
                entries: item.entries,
            });
        }
    }

    Ok((response_ids, unique))
}

/// Computes iterative topological waves (Kahn's algorithm) so every item's in-batch dependencies
/// persist in an earlier wave. Rejects cycles with `INVALID_ARGUMENT`.
pub(super) fn topological_waves<T, F>(
    items: Vec<T>,
    id_of: impl Fn(&T) -> &[u8],
    deps_of: F,
    cycle_err: &'static str,
) -> Result<Vec<Vec<T>>, Status>
where
    F: Fn(&T) -> Vec<Vec<u8>>,
{
    let n = items.len();
    if n == 0 {
        return Ok(Vec::new());
    }
    let mut id_to_idx: HashMap<Vec<u8>, usize> = HashMap::with_capacity(n);
    for (idx, item) in items.iter().enumerate() {
        id_to_idx.insert(id_of(item).to_vec(), idx);
    }

    let mut dependents: Vec<Vec<usize>> = vec![Vec::new(); n];
    let mut in_degree: Vec<usize> = vec![0; n];

    for (idx, item) in items.iter().enumerate() {
        let mut seen_deps: HashSet<usize> = HashSet::new();
        for dep_id in deps_of(item) {
            if let Some(&dep_idx) = id_to_idx.get(&dep_id) {
                if dep_idx == idx {
                    return Err(Status::invalid_argument(cycle_err));
                }
                if seen_deps.insert(dep_idx) {
                    dependents[dep_idx].push(idx);
                    in_degree[idx] += 1;
                }
            }
        }
    }

    let mut slots: Vec<Option<T>> = items.into_iter().map(Some).collect();
    let mut current_wave: Vec<usize> = (0..n).filter(|&i| in_degree[i] == 0).collect();
    let mut placed = 0usize;
    let mut waves = Vec::new();

    while !current_wave.is_empty() {
        let mut next_wave = Vec::new();
        let mut wave_items = Vec::with_capacity(current_wave.len());
        for idx in current_wave {
            placed += 1;
            if let Some(item) = slots[idx].take() {
                wave_items.push(item);
            }
            for &dep in &dependents[idx] {
                in_degree[dep] -= 1;
                if in_degree[dep] == 0 {
                    next_wave.push(dep);
                }
            }
        }
        waves.push(wave_items);
        current_wave = next_wave;
    }

    if placed != n {
        return Err(Status::invalid_argument(cycle_err));
    }
    Ok(waves)
}

impl JjServerBackendService {
    pub(super) async fn handle_write_files(
        &self,
        request: Request<WriteFilesRequest>,
    ) -> Result<Response<WriteFilesResponse>, Status> {
        let store = self.authorizer.authorize_write(&request)?;
        let req = request.into_inner();
        validate_identifier(&req.project_id, "project_id")?;

        let mut total_inline_bytes = 0usize;
        let (file_ids, unique_files) = prepare_files(
            req.files,
            jj_server_common::MAX_WRITE_FILES_COUNT,
            store.max_blob_size_bytes(),
            &mut total_inline_bytes,
        )?;
        let project_id = store
            .resolve_project_namespace(&req.project_id, "writing files")
            .await?;

        stream::iter(unique_files)
            .map(|file| {
                let store = &store;
                let project_id = &project_id;
                async move {
                    store
                        .put_file(project_id, &file.file_id, file.content)
                        .await
                }
            })
            .buffer_unordered(BATCH_WRITE_CONCURRENCY)
            .try_collect::<Vec<()>>()
            .await?;

        Ok(Response::new(WriteFilesResponse { file_ids }))
    }

    pub(super) async fn handle_batch_write(
        &self,
        request: Request<BatchWriteRequest>,
    ) -> Result<Response<BatchWriteResponse>, Status> {
        let store = self.authorizer.authorize_write(&request)?;
        let req = request.into_inner();
        validate_identifier(&req.project_id, "project_id")?;

        let total_objects = req
            .files
            .len()
            .saturating_add(req.symlinks.len())
            .saturating_add(req.trees.len())
            .saturating_add(req.commits.len());
        if total_objects > jj_server_common::MAX_BATCH_OBJECTS {
            return Err(Status::invalid_argument(format!(
                "BatchWrite contains {total_objects} objects, exceeding maximum of {}",
                jj_server_common::MAX_BATCH_OBJECTS
            )));
        }

        // Validate optional publish payload and repo write auth before writing any object.
        let prepared_publish = match req.publish {
            Some(pub_req) => {
                validate_identifier(&pub_req.repo_id, "publish.repo_id")?;
                store.ensure_repo_write_authorized(&pub_req.repo_id)?;
                self.reject_if_quarantined(&pub_req.repo_id, "BatchWrite")?;
                for old_id in &pub_req.old_op_head_ids {
                    validate_digest_len(
                        old_id,
                        jj_server_common::OPERATION_ID_LENGTH,
                        "publish.old_op_head_ids",
                    )?;
                }
                let view = pub_req.view.ok_or_else(|| {
                    Status::invalid_argument("BatchWrite publish must include view")
                })?;
                validate_view(&view)?;
                let mut operation = pub_req.operation.ok_or_else(|| {
                    Status::invalid_argument("BatchWrite publish must include operation")
                })?;
                let view_id = hash_view(&view).map_err(Status::invalid_argument)?;
                if operation.view_id.is_empty() {
                    operation.view_id = view_id.clone();
                } else if operation.view_id != view_id {
                    return Err(Status::invalid_argument(
                        "publish.operation.view_id does not match canonical hash of supplied view",
                    ));
                }
                validate_operation(&operation)?;
                let op_id = hash_operation(&operation).map_err(Status::invalid_argument)?;
                if op_id.as_slice() == jj_server_common::ROOT_OPERATION_ID_BYTES {
                    return Err(Status::invalid_argument(
                        "publish operation_id must not be ROOT_OPERATION_ID",
                    ));
                }
                Some(PreparedPublish {
                    repo_id: pub_req.repo_id,
                    view_id,
                    view,
                    op_id,
                    operation,
                    old_op_head_ids: pub_req.old_op_head_ids,
                })
            }
            None => None,
        };

        let mut total_inline_bytes = 0usize;
        let (file_ids, unique_files) = prepare_files(
            req.files,
            jj_server_common::MAX_BATCH_OBJECTS,
            store.max_blob_size_bytes(),
            &mut total_inline_bytes,
        )?;
        let (symlink_ids, unique_symlinks) =
            prepare_symlinks(req.symlinks, &mut total_inline_bytes)?;
        let (tree_ids, unique_trees) = prepare_trees(req.trees)?;

        let mut commit_ids = Vec::with_capacity(req.commits.len());
        let mut seen_commits: HashSet<Vec<u8>> = HashSet::with_capacity(req.commits.len());
        let mut unique_commits = Vec::with_capacity(req.commits.len());
        for item in req.commits {
            let mut commit = item
                .commit
                .ok_or_else(|| Status::invalid_argument("BatchCommitItem must include commit"))?;
            let commit_id = store.prepare_commit(&mut commit)?;
            commit_ids.push(commit_id.clone());
            if seen_commits.insert(commit_id) {
                unique_commits.push(commit);
            }
        }

        let tree_waves = topological_waves(
            unique_trees,
            |t| &t.tree_id,
            |t| {
                t.entries
                    .iter()
                    .filter_map(|e| match e.value.as_ref().and_then(|v| v.value.as_ref()) {
                        Some(tree_value::Value::TreeId(child_id)) => Some(child_id.clone()),
                        _ => None,
                    })
                    .collect()
            },
            "BatchWrite trees contain a dependency cycle",
        )?;

        let commit_waves = topological_waves(
            unique_commits,
            |c| &c.commit_id,
            |c| {
                c.parent_commit_ids
                    .iter()
                    .filter(|p| p.as_slice() != jj_server_common::ROOT_COMMIT_ID_BYTES)
                    .cloned()
                    .collect()
            },
            "BatchWrite commits contain a parent cycle",
        )?;

        let project_id = store
            .resolve_project_namespace(&req.project_id, "batch writing objects")
            .await?;
        if let Some(pub_req) = &prepared_publish {
            store
                .verify_repo_project(&pub_req.repo_id, &project_id, "batch writing objects")
                .await?;
        }

        // Stage 1: Files and symlinks (independent leaves).
        stream::iter(unique_files)
            .map(|file| {
                let store = &store;
                let project_id = &project_id;
                async move {
                    store
                        .put_file(project_id, &file.file_id, file.content)
                        .await
                }
            })
            .buffer_unordered(BATCH_WRITE_CONCURRENCY)
            .try_collect::<Vec<()>>()
            .await?;

        stream::iter(unique_symlinks)
            .map(|sym| {
                let store = &store;
                let project_id = &project_id;
                async move {
                    store
                        .put_symlink(project_id, &sym.symlink_id, &sym.target)
                        .await
                }
            })
            .buffer_unordered(BATCH_WRITE_CONCURRENCY)
            .try_collect::<Vec<()>>()
            .await?;

        // Stage 2: Trees in leaf-first topological waves.
        for wave in tree_waves {
            stream::iter(wave)
                .map(|tree| {
                    let store = &store;
                    let project_id = &project_id;
                    async move {
                        store
                            .put_tree(project_id, &tree.tree_id, &tree.entries)
                            .await
                    }
                })
                .buffer_unordered(BATCH_WRITE_CONCURRENCY)
                .try_collect::<Vec<()>>()
                .await?;
        }

        // Stage 3: Commits in parent-first topological waves.
        for wave in commit_waves {
            stream::iter(wave)
                .map(|mut commit| {
                    let store = &store;
                    let project_id = &project_id;
                    let metrics = &self.metrics;
                    async move {
                        store.put_commit(project_id, &mut commit).await?;
                        metrics.record_commit();
                        Ok::<(), Status>(())
                    }
                })
                .buffer_unordered(BATCH_WRITE_CONCURRENCY)
                .try_collect::<Vec<()>>()
                .await?;
        }

        // Stage 4: Optional atomic PublishOperation pinned to `project_id` after every staged
        // object is durable.
        let publish_resp = match prepared_publish {
            Some(pub_req) => {
                self.reject_if_quarantined(&pub_req.repo_id, "BatchWrite")?;
                let current_op_head_ids = store
                    .publish_operation_for_project(
                        &pub_req.repo_id,
                        &project_id,
                        &pub_req.view_id,
                        &pub_req.view,
                        &pub_req.op_id,
                        &pub_req.operation,
                        &pub_req.old_op_head_ids,
                    )
                    .await?;
                Some(PublishOperationResponse {
                    view_id: pub_req.view_id,
                    operation_id: pub_req.op_id,
                    current_op_head_ids,
                })
            }
            None => None,
        };

        Ok(Response::new(BatchWriteResponse {
            file_ids,
            symlink_ids,
            tree_ids,
            commit_ids,
            publish: publish_resp,
        }))
    }
}
