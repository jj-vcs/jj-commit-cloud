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

//! `BackendService` gRPC proxy implementation for projects, repositories, commits, symlinks,
//! trees, and files.
//!
//! # Authority and Crash-Safety Ordering
//! `WriteCommit` forwards without write-through so `ReadCommit` always caches the server's
//! authoritative commit record, while `WriteSymlink` writes through only after upstream
//! succeeds. `DeleteRepository` purges local namespace cache state, `giant_trees`, and tracked
//! repo-project bindings on success, ambiguous/partial failures, and task cancellation via
//! `DeletePurgeGuard` (keeping cache intact only on definitive non-mutating rejections).
//! `RegisterRepository` preserves warm cache when the returned `project_id` matches the daemon's
//! last-seen binding for `(upstream, repo_id)`, and purges stale namespace cache state when the
//! binding changed or an explicit `repo_id` has no previously confirmed binding; other mutable
//! and listing RPCs forward directly without caching.
//!
//! # Cross-Process and RPC Boundaries
//! Paginated tree and streaming file handlers live in sibling modules `backend_tree` and
//! `backend_file` and execute through the same `DaemonProxy` instance.

use std::sync::Arc;

use bytes::Bytes;
use jj_server_common::backend::backend_service_server::BackendService;
use jj_server_common::backend::*;
use prost::Message;
use tonic::{Request, Response, Status, Streaming};

use super::{DaemonProxy, ResolvedScope, backend_client, validate_optional_path};
use crate::cache::{CacheScope, ObjectKind};
use crate::upstream::extract_auth_header;

pub(super) fn decode_symlink_target(raw: &[u8]) -> Result<String, Status> {
    if raw.contains(&0) {
        return Err(Status::data_loss("symlink target contains NUL byte"));
    }
    String::from_utf8(raw.to_vec())
        .map_err(|e| Status::data_loss(format!("symlink target is not valid UTF-8: {e}")))
}

struct DeletePurgeGuard {
    proxy: DaemonProxy,
    target_url: String,
    repo_id: String,
    armed: bool,
}

impl DeletePurgeGuard {
    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for DeletePurgeGuard {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        // Mark the namespace as pending purge, advance `purge_epoch`, and clear in-memory L1/auth
        // and `giant_trees` immediately so no L1 or L2 read can serve stale deleted data before
        // full disk cleanup completes.
        let pending_guard = self
            .proxy
            .inner
            .cache
            .begin_pending_purge(&self.target_url, &self.repo_id);
        self.proxy
            .purge_giant_trees_for_namespace(&self.target_url, &self.repo_id);
        self.proxy
            .clear_repo_project_for_namespace(&self.target_url, &self.repo_id);
        let proxy = self.proxy.clone();
        let target_url = self.target_url.clone();
        let repo_id = self.repo_id.clone();
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn(async move {
                proxy
                    .purge_namespace_state_with_guard(&target_url, &repo_id, pending_guard)
                    .await;
            });
        } else {
            self.proxy.inner.cache.purge_namespace_blocking_with_guard(
                &self.target_url,
                &self.repo_id,
                pending_guard,
            );
            self.proxy
                .purge_giant_trees_for_namespace(&self.target_url, &self.repo_id);
            self.proxy
                .clear_repo_project_for_namespace(&self.target_url, &self.repo_id);
        }
    }
}

#[tonic::async_trait]
impl BackendService for DaemonProxy {
    async fn register_project(
        &self,
        request: Request<RegisterProjectRequest>,
    ) -> Result<Response<RegisterProjectResponse>, Status> {
        let _active = self.begin_rpc(request.metadata())?;
        let meta = request.metadata().clone();
        let out = self
            .inner
            .upstream
            .prepare_outbound(&meta, request.into_inner())?;
        let channel = self.inner.upstream.channel_for(&meta).await?;
        self.inner.cache.record_upstream_rpc();
        let mut client = backend_client(channel);
        let res = self
            .call_upstream(&meta, client.register_project(out))
            .await?;
        self.maybe_flush_stats();
        Ok(Response::new(res))
    }

    async fn register_repository(
        &self,
        request: Request<RegisterRepositoryRequest>,
    ) -> Result<Response<RegisterRepositoryResponse>, Status> {
        let _active = self.begin_rpc(request.metadata())?;
        let meta = request.metadata().clone();
        let req = request.into_inner();
        let explicit_repo_id = req.repo_id.as_deref().is_some_and(|s| !s.trim().is_empty());
        let out = self.inner.upstream.prepare_outbound(&meta, req)?;
        let target_url = self.inner.upstream.resolve_target_url(&meta)?.to_string();
        let channel = self.inner.upstream.channel_for(&meta).await?;
        let start_epoch = self.inner.cache.purge_epoch();
        self.inner.cache.record_upstream_rpc();
        let mut client = backend_client(channel);
        let res = self
            .call_upstream(&meta, client.register_repository(out))
            .await?;
        if !res.repo_id.is_empty() {
            let namespace_hex = CacheScope::namespace_hex_for(&target_url, &res.repo_id);
            let last_seen = self.last_seen_repo_project(&namespace_hex);
            let binding_unchanged = !res.project_id.is_empty()
                && last_seen.as_deref() == Some(res.project_id.as_str())
                && !self.inner.cache.is_pending_purge_hex(&namespace_hex);
            if binding_unchanged {
                // Idempotent `RegisterRepository` check (`clone --project-id`, `import-git`,
                // `export-git`) returned the same project binding: preserve the warm cache.
            } else if last_seen.is_none() && !explicit_repo_id {
                // Fresh server-allocated UUID cannot collide with pre-existing cached state; skip
                // purging to avoid unnecessary global epoch bumps and record the new binding.
                if !res.project_id.is_empty() {
                    self.record_repo_project(namespace_hex, res.project_id.clone(), start_epoch);
                }
            } else {
                // Binding changed or this is the first explicit-`repo_id` registration observed by
                // this daemon (where warm L1/L2 entries may belong to an older project after an
                // out-of-band delete+rebind or daemon restart): purge once and record the binding.
                self.purge_namespace_state(&target_url, &res.repo_id).await;
                if !res.project_id.is_empty() {
                    self.record_repo_project(
                        namespace_hex,
                        res.project_id.clone(),
                        start_epoch.wrapping_add(1),
                    );
                }
            }
        }
        self.maybe_flush_stats();
        Ok(Response::new(res))
    }

    async fn delete_repository(
        &self,
        request: Request<DeleteRepositoryRequest>,
    ) -> Result<Response<DeleteRepositoryResponse>, Status> {
        let _active = self.begin_rpc(request.metadata())?;
        let meta = request.metadata().clone();
        let req = request.into_inner();
        let repo_id = req.repo_id.clone();
        let out = self.inner.upstream.prepare_outbound(&meta, req)?;
        let target_url = self.inner.upstream.resolve_target_url(&meta)?.to_string();
        let channel = self.inner.upstream.channel_for(&meta).await?;
        self.inner.cache.record_upstream_rpc();
        let mut client = backend_client(channel);
        let mut purge_guard = DeletePurgeGuard {
            proxy: self.clone(),
            target_url: target_url.clone(),
            repo_id: repo_id.clone(),
            armed: true,
        };
        let auth_snap = self.capture_auth_snapshot();
        match client.delete_repository(out).await {
            Ok(resp) => {
                self.record_upstream_caller_from_meta(&meta, resp.metadata(), auth_snap);
                // Purge all locally cached scoped objects, authorization markers, and giant-tree
                // entries for `repo_id` unconditionally on success (even if `existed == false`,
                // e.g. deleted by another client or on an earlier attempt) so read-after-delete
                // and delete+re-register never serve stale views, operations, commits, or
                // cross-project authorized objects.
                self.purge_namespace_state(&target_url, &repo_id).await;
                purge_guard.disarm();
                self.maybe_flush_stats();
                Ok(Response::new(resp.into_inner()))
            }
            Err(status) => {
                self.evict_caller_on_unauthenticated_from_meta(&meta, &status);
                // Keep cached state intact on definitive non-mutating rejections, but purge on
                // ambiguous/partial-drain errors (`UNAVAILABLE`, `DEADLINE_EXCEEDED`, `CANCELLED`,
                // etc.) where upstream may have already deleted some or all repository rows.
                if matches!(
                    status.code(),
                    tonic::Code::InvalidArgument
                        | tonic::Code::FailedPrecondition
                        | tonic::Code::Unauthenticated
                        | tonic::Code::PermissionDenied
                        | tonic::Code::Unimplemented
                ) {
                    purge_guard.disarm();
                } else {
                    self.purge_namespace_state(&target_url, &repo_id).await;
                    purge_guard.disarm();
                }
                self.maybe_flush_stats();
                Err(status)
            }
        }
    }

    async fn read_commit(
        &self,
        request: Request<ReadCommitRequest>,
    ) -> Result<Response<ReadCommitResponse>, Status> {
        let _active = self.begin_rpc(request.metadata())?;
        let meta = request.metadata().clone();
        let req = request.into_inner();
        let commit_id = req.commit_id.clone();
        let expected_commit_id = commit_id.clone();
        let encode_commit = move |resp: ReadCommitResponse| -> Result<Bytes, Status> {
            let commit = resp
                .commit
                .ok_or_else(|| Status::not_found("upstream returned empty commit"))?;
            if !commit.commit_id.is_empty() && commit.commit_id != expected_commit_id {
                return Err(Status::internal(format!(
                    "upstream ReadCommit returned mismatched commit_id {} (expected {})",
                    hex::encode(&commit.commit_id),
                    hex::encode(&expected_commit_id),
                )));
            }
            Ok(Bytes::from(commit.encode_to_vec()))
        };
        let raw = match self.resolve_scope_for(&meta, &req.project_id)? {
            ResolvedScope::Verified {
                scope,
                target_url,
                auth_header,
                auth_fingerprint,
            } => {
                let upstream = Arc::clone(&self.inner.upstream);
                let cache_for_fetch = Arc::clone(&self.inner.cache);
                let proxy_for_fetch = self.clone();
                self.inner
                    .cache
                    .get_or_fetch_with_auth(
                        &scope,
                        auth_fingerprint,
                        ObjectKind::Commit,
                        &commit_id,
                        || async move {
                            let out = upstream.prepare_coalesced_outbound(&meta, req)?;
                            let channel = upstream.channel_for(&meta).await?;
                            cache_for_fetch.record_upstream_rpc();
                            let mut client = backend_client(channel);
                            let auth_snap = proxy_for_fetch.capture_auth_snapshot();
                            let resp = match client.read_commit(out).await {
                                Ok(resp) => {
                                    proxy_for_fetch.record_upstream_caller(
                                        &target_url,
                                        auth_header.as_deref(),
                                        resp.metadata(),
                                        auth_snap,
                                    );
                                    resp.into_inner()
                                }
                                Err(status) => {
                                    proxy_for_fetch.evict_caller_on_unauthenticated(
                                        &target_url,
                                        auth_header.as_deref(),
                                        &status,
                                    );
                                    return Err(status);
                                }
                            };
                            encode_commit(resp)
                        },
                    )
                    .await?
            }
            ResolvedScope::NeedsVerification {
                target_url,
                auth_header,
                namespace_id,
            } => {
                if !crate::cache::is_valid_id(&commit_id) {
                    return Err(Status::invalid_argument(format!(
                        "object id length {} is invalid",
                        commit_id.len()
                    )));
                }
                let cache_epoch = self.inner.cache.purge_epoch();
                let out = self.inner.upstream.prepare_outbound(&meta, req)?;
                let channel = self.inner.upstream.channel_for(&meta).await?;
                self.inner.cache.record_miss();
                self.inner.cache.record_upstream_rpc();
                let mut client = backend_client(channel);
                let auth_snap = self.capture_auth_snapshot();
                let resp = match client.read_commit(out).await {
                    Ok(resp) => resp,
                    Err(status) => {
                        self.evict_caller_on_unauthenticated(
                            &target_url,
                            Some(&auth_header),
                            &status,
                        );
                        return Err(status);
                    }
                };
                let verified_scope = self.record_upstream_caller_scope(
                    &target_url,
                    &namespace_id,
                    Some(&auth_header),
                    resp.metadata(),
                    auth_snap,
                );
                let payload = encode_commit(resp.into_inner())?;
                self.inner
                    .cache
                    .put_fetched_if_epoch_async(
                        verified_scope,
                        ObjectKind::Commit,
                        commit_id,
                        payload.clone(),
                        Some(cache_epoch),
                    )
                    .await;
                payload
            }
        };
        let decoded = Commit::decode(raw)
            .map_err(|e| Status::internal(format!("cached commit decode failed: {e}")))?;
        self.maybe_flush_stats();
        Ok(Response::new(ReadCommitResponse {
            commit: Some(decoded),
        }))
    }

    async fn write_commit(
        &self,
        request: Request<WriteCommitRequest>,
    ) -> Result<Response<WriteCommitResponse>, Status> {
        let _active = self.begin_rpc(request.metadata())?;
        let meta = request.metadata().clone();
        let req = request.into_inner();
        let out = self.inner.upstream.prepare_outbound(&meta, req)?;
        let channel = self.inner.upstream.channel_for(&meta).await?;
        self.inner.cache.record_upstream_rpc();
        let mut client = backend_client(channel);
        // Do not write-through `Commit` payloads on `WriteCommit`: `predecessors` and
        // `external_ids` are excluded from `commit_id` under first-writer-wins server semantics
        // and `WriteCommitResponse` does not echo back the winning commit. Let the first
        // `ReadCommit` fetch and cache the server's authoritative payload.
        let res = self.call_upstream(&meta, client.write_commit(out)).await?;
        self.maybe_flush_stats();
        Ok(Response::new(res))
    }

    async fn list_commits(
        &self,
        request: Request<ListCommitsRequest>,
    ) -> Result<Response<ListCommitsResponse>, Status> {
        let _active = self.begin_rpc(request.metadata())?;
        let meta = request.metadata().clone();
        let out = self
            .inner
            .upstream
            .prepare_outbound(&meta, request.into_inner())?;
        let channel = self.inner.upstream.channel_for(&meta).await?;
        self.inner.cache.record_upstream_rpc();
        let mut client = backend_client(channel);
        let res = self.call_upstream(&meta, client.list_commits(out)).await?;
        self.maybe_flush_stats();
        Ok(Response::new(res))
    }

    async fn resolve_commit_prefix(
        &self,
        request: Request<ResolveCommitPrefixRequest>,
    ) -> Result<Response<ResolveCommitPrefixResponse>, Status> {
        let _active = self.begin_rpc(request.metadata())?;
        let meta = request.metadata().clone();
        let out = self
            .inner
            .upstream
            .prepare_outbound(&meta, request.into_inner())?;
        let channel = self.inner.upstream.channel_for(&meta).await?;
        self.inner.cache.record_upstream_rpc();
        let mut client = backend_client(channel);
        let res = self
            .call_upstream(&meta, client.resolve_commit_prefix(out))
            .await?;
        self.maybe_flush_stats();
        Ok(Response::new(res))
    }

    async fn resolve_change_prefix(
        &self,
        request: Request<ResolveChangePrefixRequest>,
    ) -> Result<Response<ResolveChangePrefixResponse>, Status> {
        let _active = self.begin_rpc(request.metadata())?;
        let meta = request.metadata().clone();
        let out = self
            .inner
            .upstream
            .prepare_outbound(&meta, request.into_inner())?;
        let channel = self.inner.upstream.channel_for(&meta).await?;
        self.inner.cache.record_upstream_rpc();
        let mut client = backend_client(channel);
        let res = self
            .call_upstream(&meta, client.resolve_change_prefix(out))
            .await?;
        self.maybe_flush_stats();
        Ok(Response::new(res))
    }
    async fn read_tree(
        &self,
        request: Request<ReadTreeRequest>,
    ) -> Result<Response<ReadTreeResponse>, Status> {
        self.handle_read_tree(request).await
    }
    async fn write_tree(
        &self,
        request: Request<WriteTreeRequest>,
    ) -> Result<Response<WriteTreeResponse>, Status> {
        self.handle_write_tree(request).await
    }
    type ReadFileStream = super::backend_file::DaemonReadFileStream;
    async fn read_file(
        &self,
        request: Request<ReadFileRequest>,
    ) -> Result<Response<Self::ReadFileStream>, Status> {
        self.handle_read_file(request).await
    }
    async fn write_file(
        &self,
        request: Request<WriteFileRequest>,
    ) -> Result<Response<WriteFileResponse>, Status> {
        self.handle_write_file(request).await
    }
    async fn write_file_stream(
        &self,
        request: Request<Streaming<WriteFileChunk>>,
    ) -> Result<Response<WriteFileResponse>, Status> {
        self.handle_write_file_stream(request).await
    }

    async fn read_symlink(
        &self,
        request: Request<ReadSymlinkRequest>,
    ) -> Result<Response<ReadSymlinkResponse>, Status> {
        let _active = self.begin_rpc(request.metadata())?;
        let meta = request.metadata().clone();
        let req = request.into_inner();
        let resolved = self.resolve_scope_for(&meta, &req.project_id)?;
        validate_optional_path(&req.path)?;
        let symlink_id = req.symlink_id.clone();
        let encode_symlink = |resp: ReadSymlinkResponse| -> Result<Bytes, Status> {
            let bytes = resp.target.into_bytes();
            if bytes.contains(&0) {
                return Err(Status::data_loss("symlink target contains NUL byte"));
            }
            Ok(Bytes::from(bytes))
        };
        let raw = match resolved {
            ResolvedScope::Verified {
                scope,
                target_url,
                auth_header,
                auth_fingerprint,
            } => {
                let upstream = Arc::clone(&self.inner.upstream);
                let cache_for_fetch = Arc::clone(&self.inner.cache);
                let proxy_for_fetch = self.clone();
                self.inner
                    .cache
                    .get_or_fetch_with_auth(
                        &scope,
                        auth_fingerprint,
                        ObjectKind::Symlink,
                        &symlink_id,
                        || async move {
                            let out = upstream.prepare_coalesced_outbound(&meta, req)?;
                            let channel = upstream.channel_for(&meta).await?;
                            cache_for_fetch.record_upstream_rpc();
                            let mut client = backend_client(channel);
                            let auth_snap = proxy_for_fetch.capture_auth_snapshot();
                            let resp = match client.read_symlink(out).await {
                                Ok(resp) => {
                                    proxy_for_fetch.record_upstream_caller(
                                        &target_url,
                                        auth_header.as_deref(),
                                        resp.metadata(),
                                        auth_snap,
                                    );
                                    resp.into_inner()
                                }
                                Err(status) => {
                                    proxy_for_fetch.evict_caller_on_unauthenticated(
                                        &target_url,
                                        auth_header.as_deref(),
                                        &status,
                                    );
                                    return Err(status);
                                }
                            };
                            encode_symlink(resp)
                        },
                    )
                    .await?
            }
            ResolvedScope::NeedsVerification {
                target_url,
                auth_header,
                namespace_id,
            } => {
                if !crate::cache::is_valid_id(&symlink_id) {
                    return Err(Status::invalid_argument(format!(
                        "object id length {} is invalid",
                        symlink_id.len()
                    )));
                }
                let cache_epoch = self.inner.cache.purge_epoch();
                let out = self.inner.upstream.prepare_outbound(&meta, req)?;
                let channel = self.inner.upstream.channel_for(&meta).await?;
                self.inner.cache.record_miss();
                self.inner.cache.record_upstream_rpc();
                let mut client = backend_client(channel);
                let auth_snap = self.capture_auth_snapshot();
                let resp = match client.read_symlink(out).await {
                    Ok(resp) => resp,
                    Err(status) => {
                        self.evict_caller_on_unauthenticated(
                            &target_url,
                            Some(&auth_header),
                            &status,
                        );
                        return Err(status);
                    }
                };
                let verified_scope = self.record_upstream_caller_scope(
                    &target_url,
                    &namespace_id,
                    Some(&auth_header),
                    resp.metadata(),
                    auth_snap,
                );
                let payload = encode_symlink(resp.into_inner())?;
                self.inner
                    .cache
                    .put_fetched_if_epoch_async(
                        verified_scope,
                        ObjectKind::Symlink,
                        symlink_id,
                        payload.clone(),
                        Some(cache_epoch),
                    )
                    .await;
                payload
            }
        };
        let target = decode_symlink_target(&raw)?;
        self.maybe_flush_stats();
        Ok(Response::new(ReadSymlinkResponse { target }))
    }

    async fn write_symlink(
        &self,
        request: Request<WriteSymlinkRequest>,
    ) -> Result<Response<WriteSymlinkResponse>, Status> {
        let _active = self.begin_rpc(request.metadata())?;
        let meta = request.metadata().clone();
        let req = request.into_inner();
        let target_url = self.inner.upstream.resolve_target_url(&meta)?.to_string();
        let auth_header = extract_auth_header(&meta)?;
        let project_id = req.project_id.clone();
        validate_optional_path(&req.path)?;
        let cache_epoch = self.inner.cache.purge_epoch();
        let target_bytes = Bytes::from(req.target.clone().into_bytes());
        let out = self.inner.upstream.prepare_outbound(&meta, req)?;
        let channel = self.inner.upstream.channel_for(&meta).await?;
        self.inner.cache.record_upstream_rpc();
        let mut client = backend_client(channel);
        let auth_snap = self.capture_auth_snapshot();
        let resp = match client.write_symlink(out).await {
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
        self.inner
            .cache
            .put_write_through_if_epoch_async(
                scope,
                ObjectKind::Symlink,
                res.symlink_id.clone(),
                target_bytes,
                Some(cache_epoch),
            )
            .await;
        self.maybe_flush_stats();
        Ok(Response::new(res))
    }

    async fn write_files(
        &self,
        request: Request<WriteFilesRequest>,
    ) -> Result<Response<WriteFilesResponse>, Status> {
        self.handle_write_files(request).await
    }

    async fn batch_write(
        &self,
        request: Request<BatchWriteRequest>,
    ) -> Result<Response<BatchWriteResponse>, Status> {
        self.handle_batch_write(request).await
    }
}
