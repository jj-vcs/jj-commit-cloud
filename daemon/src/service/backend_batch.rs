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

//! Synchronous write-through `WriteFiles` and `BatchWrite` handlers for [`DaemonProxy`].
//!
//! # Authority and Crash-Safety Ordering
//! Forwards `WriteFiles` and `BatchWrite` synchronously to jj-server before populating
//! local L1/L2 cache entries. Commits are intentionally skipped on write so subsequent
//! `ReadCommit` calls cache the server's authoritative first-writer commit record.
//!
//! # Concurrency and Merge Invariants
//! Files, symlinks, and trees (when all referenced file sizes are known locally) cache under
//! the verified project scope; optional published views and operations cache under the
//! verified repository scope, guarded by the pre-call `purge_epoch`.

use std::collections::HashSet;

use bytes::Bytes;
use jj_server_common::backend::{
    BatchWriteRequest, BatchWriteResponse, ReadTreeResponse, TreeEntry, WriteFilesRequest,
    WriteFilesResponse, tree_value,
};
use jj_server_common::with_canonical_head_ids;
use prost::Message as _;
use tonic::{Request, Response, Status};

use super::backend_tree::validate_sorted_tree_entries;
use super::{DaemonProxy, backend_client, validate_optional_path};
use crate::cache::{CacheScope, ObjectKind};
use crate::upstream::extract_auth_header;

fn estimated_cached_tree_bytes(entries: &[TreeEntry]) -> usize {
    let mut bytes = 1usize
        .saturating_add(prost::length_delimiter_len(
            jj_server_common::TREE_ID_LENGTH,
        ))
        .saturating_add(jj_server_common::TREE_ID_LENGTH);
    for entry in entries {
        let entry_len = entry.encoded_len();
        let field_len = 1usize
            .saturating_add(prost::length_delimiter_len(entry_len))
            .saturating_add(entry_len);
        bytes = bytes.saturating_add(field_len);
    }
    bytes
}

impl DaemonProxy {
    fn is_caching_enabled(&self) -> bool {
        self.inner.cache.max_l1_object_bytes() > 0 || self.inner.cache.max_l2_object_bytes() > 0
    }

    fn is_blob_cacheable(&self, len: usize) -> bool {
        let max_l1 = self.inner.cache.max_l1_object_bytes();
        let max_l2 = self.inner.cache.max_l2_object_bytes();
        (max_l1 > 0 && len <= max_l1) || (max_l2 > 0 && (len as u64) <= max_l2)
    }

    async fn cache_written_files(
        &self,
        scope: &CacheScope,
        file_ids: &[Vec<u8>],
        contents: Vec<Option<Bytes>>,
        cache_epoch: u64,
    ) {
        if file_ids.len() != contents.len() {
            return;
        }
        let mut seen: HashSet<&[u8]> = HashSet::with_capacity(file_ids.len());
        for (file_id, content_opt) in file_ids.iter().zip(contents) {
            if let Some(content) = content_opt
                && seen.insert(file_id.as_slice())
            {
                self.inner
                    .cache
                    .put_write_through_if_epoch_async(
                        scope.clone(),
                        ObjectKind::File,
                        file_id.clone(),
                        content,
                        Some(cache_epoch),
                    )
                    .await;
            }
        }
    }

    async fn cache_written_tree(
        &self,
        scope: &CacheScope,
        tree_id: &[u8],
        mut sorted_entries: Vec<TreeEntry>,
        cache_epoch: u64,
    ) {
        sorted_entries.sort_by(|a, b| a.name.as_bytes().cmp(b.name.as_bytes()));
        if validate_sorted_tree_entries(&sorted_entries).is_err() {
            return;
        }
        let file_ids: Vec<Vec<u8>> = sorted_entries
            .iter()
            .filter_map(
                |entry| match entry.value.as_ref().and_then(|v| v.value.as_ref()) {
                    Some(tree_value::Value::File(f)) => Some(f.id.clone()),
                    _ => None,
                },
            )
            .collect();
        let sizes = self
            .inner
            .cache
            .blob_sizes_async(scope.clone(), file_ids)
            .await;
        let mut size_iter = sizes.into_iter();
        let mut all_file_sizes_known = true;
        for entry in &mut sorted_entries {
            if let Some(tree_value::Value::File(f)) =
                entry.value.as_mut().and_then(|v| v.value.as_mut())
            {
                if let Some(sz) = size_iter.next().flatten() {
                    f.size_bytes = Some(sz);
                } else {
                    all_file_sizes_known = false;
                }
            }
        }
        if all_file_sizes_known && sorted_entries.len() <= self.inner.max_cached_tree_entries {
            let cached_tree = ReadTreeResponse {
                tree_id: tree_id.to_vec(),
                entries: sorted_entries,
                next_page_token: String::new(),
            };
            if cached_tree.encoded_len() <= self.inner.max_cached_tree_bytes {
                self.inner
                    .cache
                    .put_write_through_if_epoch_async(
                        scope.clone(),
                        ObjectKind::Tree,
                        tree_id.to_vec(),
                        Bytes::from(cached_tree.encode_to_vec()),
                        Some(cache_epoch),
                    )
                    .await;
            }
        }
    }

    pub(super) async fn handle_write_files(
        &self,
        request: Request<WriteFilesRequest>,
    ) -> Result<Response<WriteFilesResponse>, Status> {
        let _active = self.begin_rpc(request.metadata())?;
        let meta = request.metadata().clone();
        let req = request.into_inner();
        let target_url = self.inner.upstream.resolve_target_url(&meta)?.to_string();
        let auth_header = extract_auth_header(&meta)?;
        let project_id = req.project_id.clone();
        for item in &req.files {
            validate_optional_path(&item.path)?;
        }
        let cache_epoch = self.inner.cache.purge_epoch();
        let total_file_bytes: usize = req
            .files
            .iter()
            .fold(0usize, |acc, f| acc.saturating_add(f.content.len()));
        let contents: Option<Vec<Option<Bytes>>> = (req.files.len()
            <= jj_server_common::MAX_WRITE_FILES_COUNT
            && total_file_bytes <= jj_server_common::MAX_BATCH_FILE_BYTES)
            .then(|| {
                req.files
                    .iter()
                    .map(|f| {
                        self.is_blob_cacheable(f.content.len())
                            .then(|| Bytes::copy_from_slice(&f.content))
                    })
                    .collect()
            });

        let out = self.inner.upstream.prepare_outbound(&meta, req)?;
        let channel = self.inner.upstream.channel_for(&meta).await?;
        self.inner.cache.record_upstream_rpc();
        let mut client = backend_client(channel);
        let auth_snap = self.capture_auth_snapshot();
        let resp = match client.write_files(out).await {
            Ok(resp) => resp,
            Err(status) => {
                self.evict_caller_on_unauthenticated(&target_url, auth_header.as_deref(), &status);
                return Err(status);
            }
        };
        let scope = self.record_upstream_caller_scope(
            &target_url,
            &project_id,
            auth_header.as_deref(),
            resp.metadata(),
            auth_snap,
        );
        let res = resp.into_inner();
        if let Some(contents) = contents {
            self.cache_written_files(&scope, &res.file_ids, contents, cache_epoch)
                .await;
        }
        self.maybe_flush_stats();
        Ok(Response::new(res))
    }

    pub(super) async fn handle_batch_write(
        &self,
        request: Request<BatchWriteRequest>,
    ) -> Result<Response<BatchWriteResponse>, Status> {
        let _active = self.begin_rpc(request.metadata())?;
        let meta = request.metadata().clone();
        let req = request.into_inner();
        let target_url = self.inner.upstream.resolve_target_url(&meta)?.to_string();
        let auth_header = extract_auth_header(&meta)?;
        let project_id = req.project_id.clone();
        for item in &req.files {
            validate_optional_path(&item.path)?;
        }
        for item in &req.symlinks {
            validate_optional_path(&item.path)?;
        }
        for item in &req.trees {
            validate_optional_path(&item.path)?;
        }

        let cache_epoch = self.inner.cache.purge_epoch();
        let total_objects = req
            .files
            .len()
            .saturating_add(req.symlinks.len())
            .saturating_add(req.trees.len())
            .saturating_add(req.commits.len());
        let within_object_cap = total_objects <= jj_server_common::MAX_BATCH_OBJECTS;
        let total_inline_blob_bytes: usize = req
            .files
            .iter()
            .fold(0usize, |acc, f| acc.saturating_add(f.content.len()))
            .saturating_add(
                req.symlinks
                    .iter()
                    .fold(0usize, |acc, s| acc.saturating_add(s.target.len())),
            );
        let within_inline_blob_cap =
            total_inline_blob_bytes <= jj_server_common::MAX_BATCH_FILE_BYTES;
        let can_cache_batch =
            within_object_cap && within_inline_blob_cap && self.is_caching_enabled();
        let file_contents: Option<Vec<Option<Bytes>>> = can_cache_batch.then(|| {
            req.files
                .iter()
                .map(|f| {
                    self.is_blob_cacheable(f.content.len())
                        .then(|| Bytes::copy_from_slice(&f.content))
                })
                .collect()
        });
        let symlink_targets: Option<Vec<Option<Bytes>>> = can_cache_batch.then(|| {
            req.symlinks
                .iter()
                .map(|s| {
                    self.is_blob_cacheable(s.target.len())
                        .then(|| Bytes::copy_from_slice(s.target.as_bytes()))
                })
                .collect()
        });
        let max_batch_tree_bytes = self
            .inner
            .max_cached_tree_bytes
            .min(jj_server_common::MAX_BATCH_FILE_BYTES);
        let tree_entries: Option<Vec<Option<Vec<TreeEntry>>>> = can_cache_batch.then(|| {
            let mut cloned_tree_bytes: usize = 0;
            req.trees
                .iter()
                .map(|t| {
                    if t.entries.len() > self.inner.max_cached_tree_entries {
                        return None;
                    }
                    let est_bytes = estimated_cached_tree_bytes(&t.entries);
                    let next_total = cloned_tree_bytes.saturating_add(est_bytes);
                    if est_bytes <= self.inner.max_cached_tree_bytes
                        && next_total <= max_batch_tree_bytes
                        && self.is_blob_cacheable(est_bytes)
                    {
                        cloned_tree_bytes = next_total;
                        Some(t.entries.clone())
                    } else {
                        None
                    }
                })
                .collect()
        });
        let publish_clone = req
            .publish
            .as_ref()
            .filter(|_| can_cache_batch)
            .and_then(|p| {
                let view = p
                    .view
                    .as_ref()
                    .filter(|v| self.is_blob_cacheable(v.encoded_len()))
                    .cloned();
                let operation = p
                    .operation
                    .as_ref()
                    .filter(|op| {
                        let extra_view_id_bytes = if op.view_id.is_empty() {
                            1usize
                                .saturating_add(prost::length_delimiter_len(
                                    jj_server_common::VIEW_ID_LENGTH,
                                ))
                                .saturating_add(jj_server_common::VIEW_ID_LENGTH)
                        } else {
                            0
                        };
                        self.is_blob_cacheable(op.encoded_len().saturating_add(extra_view_id_bytes))
                    })
                    .cloned();
                (view.is_some() || operation.is_some())
                    .then(|| (p.repo_id.clone(), view, operation))
            });

        let out = self.inner.upstream.prepare_outbound(&meta, req)?;
        let channel = self.inner.upstream.channel_for(&meta).await?;
        self.inner.cache.record_upstream_rpc();
        let mut client = backend_client(channel);
        let auth_snap = self.capture_auth_snapshot();
        let resp = match client.batch_write(out).await {
            Ok(resp) => resp,
            Err(status) => {
                self.evict_caller_on_unauthenticated(&target_url, auth_header.as_deref(), &status);
                return Err(status);
            }
        };
        let resp_meta = resp.metadata().clone();
        let project_scope = self.record_upstream_caller_scope(
            &target_url,
            &project_id,
            auth_header.as_deref(),
            &resp_meta,
            auth_snap,
        );
        let res = resp.into_inner();

        if let Some(file_contents) = file_contents {
            self.cache_written_files(&project_scope, &res.file_ids, file_contents, cache_epoch)
                .await;
        }

        if let Some(symlink_targets) = symlink_targets
            && res.symlink_ids.len() == symlink_targets.len()
        {
            let mut seen: HashSet<&[u8]> = HashSet::with_capacity(res.symlink_ids.len());
            for (sym_id, target_opt) in res.symlink_ids.iter().zip(symlink_targets) {
                if let Some(target) = target_opt
                    && seen.insert(sym_id.as_slice())
                {
                    self.inner
                        .cache
                        .put_write_through_if_epoch_async(
                            project_scope.clone(),
                            ObjectKind::Symlink,
                            sym_id.clone(),
                            target,
                            Some(cache_epoch),
                        )
                        .await;
                }
            }
        }

        if let Some(tree_entries) = tree_entries
            && res.tree_ids.len() == tree_entries.len()
        {
            let mut seen: HashSet<&[u8]> = HashSet::with_capacity(res.tree_ids.len());
            for (tree_id, entries_opt) in res.tree_ids.iter().zip(tree_entries) {
                if let Some(entries) = entries_opt
                    && seen.insert(tree_id.as_slice())
                {
                    self.cache_written_tree(&project_scope, tree_id, entries, cache_epoch)
                        .await;
                }
            }
        }

        if let (Some((repo_id, view_opt, op_opt)), Some(pub_res)) = (publish_clone, &res.publish) {
            let repo_scope = self.record_upstream_caller_scope(
                &target_url,
                &repo_id,
                auth_header.as_deref(),
                &resp_meta,
                auth_snap,
            );
            if let Some(v) = view_opt {
                self.inner
                    .cache
                    .put_write_through_if_epoch_async(
                        repo_scope.clone(),
                        ObjectKind::View,
                        pub_res.view_id.clone(),
                        Bytes::from(with_canonical_head_ids(&v).encode_to_vec()),
                        Some(cache_epoch),
                    )
                    .await;
            }
            if let Some(mut op) = op_opt {
                op.view_id = pub_res.view_id.clone();
                self.inner
                    .cache
                    .put_write_through_if_epoch_async(
                        repo_scope,
                        ObjectKind::Operation,
                        pub_res.operation_id.clone(),
                        Bytes::from(op.encode_to_vec()),
                        Some(cache_epoch),
                    )
                    .await;
            }
        }

        self.maybe_flush_stats();
        Ok(Response::new(res))
    }
}
