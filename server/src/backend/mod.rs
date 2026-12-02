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

//! gRPC `BackendService` implementation backed by [`CompositeStore`] via [`AuthorizedStoreFactory`].
//!
//! # Authority and Crash-Safety Ordering
//! Every RPC handler obtains a request-scoped [`AuthorizedStore`] from [`AuthorizedStoreFactory`]
//! before touching storage, enforcing OIDC actor repository-suffix policy and server-verified
//! commit attribution unconditionally. `WriteFile` and `WriteFileStream` persist file payloads
//! to `BlobStore` before publishing `BlobRecord` rows in `MetadataStore`. `WriteTree` and
//! `WriteCommit` delegate batched dependency checks to `CompositeStore` before exposing parent
//! directory or commit graph records, and `WriteCommit` verifies canonical Git SHA-1 digest
//! parity on any client-supplied `commit_id` or `raw_git_commit`.
//!
//! # Concurrency and Merge Invariants
//! All object mutations (`WriteFile`, `WriteFileStream`, `WriteSymlink`, `WriteTree`,
//! `WriteCommit`) are idempotent content-addressed writes keyed by 20-byte Git SHA-1
//! digests, allowing parallel client uploads without server-side locks.
//!
//! # Cross-Process and RPC Boundaries
//! `ReadFile` and `WriteFileStream` stream payloads in 64 KiB frames (`FILE_STREAM_CHUNK_SIZE`),
//! with large or memory-pressured `WriteFileStream` uploads spilling to disk under a bounded
//! server-wide spill budget (`DEFAULT_STREAM_SPILL_BUDGET_BYTES`), while `ReadTree` returns
//! entries sorted in UTF-8 `RepoPathComponent` byte order with `File.size_bytes` populated
//! from `MetadataStore` and optional cursor pagination.

use std::collections::{HashSet, VecDeque};
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use bytes::{Bytes, BytesMut};
use tokio::io::AsyncWriteExt as _;
use tokio::sync::OwnedSemaphorePermit;
use tokio_stream::StreamExt;
use tracing::{error, info};

use jj_server_common::backend::backend_service_server::BackendService;
use jj_server_common::backend::*;

use crate::auth::{AuthorizedStore, AuthorizedStoreFactory, ReadAccess, WriteAccess};
use crate::hash_utils::{compute_git_tree_hash, try_compute_git_blob_hash};
use crate::jj_lib_adapters::MAX_ANCESTRY_WALK_COMMITS;
use crate::metrics::ServerMetrics;
use crate::reconcile_op_heads::{ReconcileKillSwitch, ReconcileRepoMode, quarantine_status};
use crate::store::{
    CompositeStore, IdPrefixResolution, StoreError, hex_prefix_byte_bounds,
    normalize_change_id_prefix_to_hex,
};
use crate::workspace_actions::WorkspaceRepoCleanup;

mod batch;

const MAX_IDENTIFIER_LEN: usize = 128;
const MAX_DISPLAY_NAME_LEN: usize = 256;
/// Largest file the server accepts through `WriteFile`, `WriteFileStream`, `WriteFiles` or
/// `BatchWrite` (512 MiB), as `backend.proto` documents.
/// [`JjServerBackendService::with_max_file_bytes`] can lower it, never raise it.
pub const MAX_STREAM_FILE_BYTES: u64 = 512 * 1024 * 1024;
/// Uploads exceeding 4 MiB (or arriving while the server-wide streaming memory budget is
/// saturated) spill automatically to a temporary file on disk to keep peak server RAM bounded.
pub const DEFAULT_WRITE_STREAM_SPILL_THRESHOLD_BYTES: usize = 4 * 1024 * 1024;
/// Default server-wide disk budget (1 GiB) for temporary files created when `WriteFileStream`
/// uploads spill to disk.
pub const DEFAULT_STREAM_SPILL_BUDGET_BYTES: u64 = 1024 * 1024 * 1024;
/// Granularity for spill disk semaphore permits (1 KiB) so multi-GiB budgets never overflow
/// `u32` permit counts or 32-bit `Semaphore::MAX_PERMITS`.
const STREAM_SPILL_PERMIT_QUANTUM_BYTES: u64 = 1024;
const SPILL_BUDGET_EXHAUSTED_MSG: &str = "server upload spill disk budget exhausted; retry later";

fn spill_budget_permits(budget_bytes: u64) -> usize {
    let permits = budget_bytes / STREAM_SPILL_PERMIT_QUANTUM_BYTES;
    usize::try_from(permits)
        .unwrap_or(usize::MAX)
        .min(tokio::sync::Semaphore::MAX_PERMITS)
}

fn spill_permits_for_bytes(bytes: u64, max_budget_bytes: u64) -> Result<u32, tonic::Status> {
    u32::try_from(bytes.div_ceil(STREAM_SPILL_PERMIT_QUANTUM_BYTES)).map_err(|_| {
        tonic::Status::resource_exhausted(format!(
            "WriteFileStream upload size {bytes} exceeds configured server upload spill disk budget ({max_budget_bytes} bytes)"
        ))
    })
}

fn normalize_optional_name<'a>(
    raw: Option<&'a str>,
    field: &str,
) -> Result<Option<&'a str>, tonic::Status> {
    let Some(trimmed) = raw.map(str::trim).filter(|s| !s.is_empty()) else {
        return Ok(None);
    };
    if trimmed.chars().count() > MAX_DISPLAY_NAME_LEN {
        return Err(tonic::Status::invalid_argument(format!(
            "{field} must be at most {MAX_DISPLAY_NAME_LEN} characters"
        )));
    }
    if trimmed.chars().any(char::is_control) {
        return Err(tonic::Status::invalid_argument(format!(
            "{field} must not contain control characters"
        )));
    }
    Ok(Some(trimmed))
}

pub(crate) fn validate_identifier(id: &str, field: &str) -> Result<(), tonic::Status> {
    if id.is_empty() || id.len() > MAX_IDENTIFIER_LEN || id == "." || id == ".." {
        return Err(tonic::Status::invalid_argument(format!(
            "{field} must be 1..={MAX_IDENTIFIER_LEN} ASCII identifier characters (excluding '.' and '..')"
        )));
    }
    if !id
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
    {
        return Err(tonic::Status::invalid_argument(format!(
            "{field} contains disallowed characters (allowed: ASCII alphanumeric, '-', '_', '.')"
        )));
    }
    Ok(())
}

pub(crate) fn validate_digest_len(
    bytes: &[u8],
    expected_len: usize,
    field: &str,
) -> Result<(), tonic::Status> {
    if bytes.len() != expected_len {
        return Err(tonic::Status::invalid_argument(format!(
            "{field} must be {expected_len} bytes (got {} bytes)",
            bytes.len()
        )));
    }
    Ok(())
}

fn validate_optional_path(path: &str) -> Result<(), tonic::Status> {
    jj_server_common::validate_optional_repo_path(path).map_err(tonic::Status::invalid_argument)
}

#[derive(Clone)]
pub struct JjServerBackendService {
    authorizer: AuthorizedStoreFactory,
    write_stream_spill_threshold: usize,
    stream_spill_budget: Arc<tokio::sync::Semaphore>,
    stream_spill_budget_permits: usize,
    spill_dir: Option<PathBuf>,
    max_file_bytes: u64,
    metrics: ServerMetrics,
    reconcile_kill_switch: ReconcileKillSwitch,
    workspace_repo_cleanup: Option<WorkspaceRepoCleanup>,
}

impl JjServerBackendService {
    pub fn new(store: Arc<CompositeStore>) -> Self {
        Self::with_metrics(store, ServerMetrics::new())
    }

    pub fn with_metrics(store: Arc<CompositeStore>, metrics: ServerMetrics) -> Self {
        Self::with_authorized_store(AuthorizedStoreFactory::new(store), metrics)
    }

    pub fn with_authorized_store(
        authorizer: AuthorizedStoreFactory,
        metrics: ServerMetrics,
    ) -> Self {
        let stream_spill_budget_permits = spill_budget_permits(DEFAULT_STREAM_SPILL_BUDGET_BYTES);
        Self {
            authorizer,
            write_stream_spill_threshold: DEFAULT_WRITE_STREAM_SPILL_THRESHOLD_BYTES,
            stream_spill_budget: Arc::new(tokio::sync::Semaphore::new(stream_spill_budget_permits)),
            stream_spill_budget_permits,
            spill_dir: None,
            max_file_bytes: MAX_STREAM_FILE_BYTES,
            metrics,
            reconcile_kill_switch: ReconcileKillSwitch::new(),
            workspace_repo_cleanup: None,
        }
    }

    pub fn with_reconcile_kill_switch(mut self, kill_switch: ReconcileKillSwitch) -> Self {
        self.reconcile_kill_switch = kill_switch;
        self
    }

    pub(super) fn reject_if_quarantined(
        &self,
        repo_id: &str,
        rpc: &'static str,
    ) -> Result<(), tonic::Status> {
        if self.reconcile_kill_switch.mode_for(repo_id) == ReconcileRepoMode::Quarantine {
            tracing::debug!(
                repo_id = %repo_id,
                rpc,
                "Batch operation publish rejected because repository is quarantined by per-repo kill switch"
            );
            self.metrics.record_reconcile_kill_switch_quarantine();
            return Err(quarantine_status(repo_id));
        }
        Ok(())
    }

    /// Attaches a cleanup handle so `DeleteRepository` synchronizes with the thin-client
    /// `Workspaces` service and evicts `RepoCache` entries and replica-local indexes.
    pub fn with_workspace_repo_cleanup(mut self, cleanup: WorkspaceRepoCleanup) -> Self {
        self.workspace_repo_cleanup = Some(cleanup);
        self
    }

    pub fn with_write_stream_spill_threshold(mut self, bytes: usize) -> Self {
        self.write_stream_spill_threshold = bytes;
        self
    }

    /// Configures the server-wide disk budget for spilled `WriteFileStream` temporary files.
    ///
    /// Accounting uses 1 KiB permit quanta (rounding the configured budget down and each
    /// upload's reservation up) so aggregate spilled disk usage never exceeds `bytes`.
    pub fn with_stream_spill_budget_bytes(mut self, bytes: u64) -> Self {
        let permits = spill_budget_permits(bytes);
        self.stream_spill_budget = Arc::new(tokio::sync::Semaphore::new(permits));
        self.stream_spill_budget_permits = permits;
        self
    }

    /// Lowers the largest file the server accepts through `WriteFile`, `WriteFileStream`,
    /// `WriteFiles` and `BatchWrite`. Values above [`MAX_STREAM_FILE_BYTES`] are clamped to it,
    /// since `backend.proto` documents that as the cap. The blob store's own cap still applies
    /// when it is lower.
    pub fn with_max_file_bytes(mut self, bytes: u64) -> Self {
        self.max_file_bytes = bytes.min(MAX_STREAM_FILE_BYTES);
        self
    }

    /// Configures the directory where spilled `WriteFileStream` temporary files are created.
    /// When unset (the default), temporary files are created in the system temp directory.
    pub fn with_spill_dir(mut self, dir: impl Into<PathBuf>) -> Self {
        self.spill_dir = Some(dir.into());
        self
    }

    pub fn with_actor_repo_suffix_enforcement(mut self, enforce: bool) -> Self {
        self.authorizer = self.authorizer.with_actor_repo_suffix_enforcement(enforce);
        self
    }

    pub fn stream_spill_budget(&self) -> &Arc<tokio::sync::Semaphore> {
        &self.stream_spill_budget
    }

    fn max_spill_budget_bytes(&self) -> u64 {
        (self.stream_spill_budget_permits as u64).saturating_mul(STREAM_SPILL_PERMIT_QUANTUM_BYTES)
    }

    /// The largest file this server accepts: [`Self::with_max_file_bytes`], or the blob
    /// store's cap when it is lower.
    fn max_file_bytes(&self, store: &AuthorizedStore<'_, WriteAccess>) -> u64 {
        store
            .max_blob_size_bytes()
            .map_or(self.max_file_bytes, |cap| cap.min(self.max_file_bytes))
    }

    fn max_in_memory_stream_bytes(&self, store: &AuthorizedStore<'_, WriteAccess>) -> u64 {
        self.write_stream_spill_threshold
            .min(store.stream_memory_budget_bytes()) as u64
    }

    fn check_spill_budget_capacity(
        &self,
        required_bytes: u64,
        must_spill: bool,
    ) -> Result<(), tonic::Status> {
        let max_budget_bytes = self.max_spill_budget_bytes();
        if must_spill && required_bytes > max_budget_bytes {
            return Err(tonic::Status::resource_exhausted(format!(
                "WriteFileStream upload size {required_bytes} exceeds configured server upload spill disk budget ({max_budget_bytes} bytes)"
            )));
        }
        Ok(())
    }

    fn try_acquire_spill_permits(
        &self,
        permits: u32,
    ) -> Result<OwnedSemaphorePermit, tonic::Status> {
        self.stream_spill_budget
            .clone()
            .try_acquire_many_owned(permits)
            .map_err(|_| tonic::Status::resource_exhausted(SPILL_BUDGET_EXHAUSTED_MSG))
    }
}

struct DiskSpillFile {
    // Field drop order is declaration order:
    // 1. `writer` closes the cloned file handle first.
    // 2. `named` closes the primary handle and unlinks the temp file so disk space is freed.
    // 3. `spill_permit` returns the server-wide spill budget only after unlink completes.
    writer: Option<tokio::fs::File>,
    named: tempfile::NamedTempFile,
    spill_permit: OwnedSemaphorePermit,
    spilled_bytes: u64,
}

impl DiskSpillFile {
    fn path(&self) -> &std::path::Path {
        self.named.path()
    }

    async fn write_all(&mut self, data: &[u8]) -> std::io::Result<()> {
        self.writer
            .as_mut()
            .expect("spill writer is open until flush_and_close")
            .write_all(data)
            .await
    }

    async fn flush_and_close(&mut self) -> Result<(), tonic::Status> {
        if let Some(mut writer) = self.writer.take() {
            writer.flush().await.map_err(|e| {
                error!(error = %e, "Failed to flush upload spill file");
                tonic::Status::internal("internal server error")
            })?;
            drop(writer);
        }
        Ok(())
    }
}

enum StreamStaging {
    Memory {
        buf: BytesMut,
        permit: Option<OwnedSemaphorePermit>,
    },
    Disk(DiskSpillFile),
}

async fn create_spill_file(
    spill_dir: Option<PathBuf>,
    spill_permit: OwnedSemaphorePermit,
) -> Result<DiskSpillFile, tonic::Status> {
    let deadline = crate::resilience::current_rpc_deadline();
    let metrics = crate::resilience::current_rpc_metrics();
    if crate::resilience::remaining_rpc_deadline().is_some_and(|r| r.is_zero()) {
        return Err(tonic::Status::deadline_exceeded(
            "request deadline exceeded",
        ));
    }
    let dispatch = tracing::dispatcher::get_default(Clone::clone);
    let span = tracing::Span::current();
    let handle = tokio::task::spawn_blocking(move || {
        let _dispatch = tracing::dispatcher::set_default(&dispatch);
        let _entered = span.enter();
        if deadline.is_some_and(|d| d <= std::time::Instant::now()) {
            return Err(tonic::Status::deadline_exceeded(
                "request deadline exceeded",
            ));
        }
        let named = match spill_dir {
            Some(dir) => tempfile::NamedTempFile::new_in(dir),
            None => tempfile::NamedTempFile::new(),
        }
        .map_err(|e| {
            error!(error = %e, "Failed to create upload spill file");
            tonic::Status::internal("internal server error")
        })?;
        let std_file = named.as_file().try_clone().map_err(|e| {
            error!(error = %e, "Failed to clone upload spill file handle");
            tonic::Status::internal("internal server error")
        })?;
        Ok::<_, tonic::Status>(DiskSpillFile {
            writer: Some(tokio::fs::File::from_std(std_file)),
            named,
            spill_permit,
            spilled_bytes: 0,
        })
    });
    let join_res = match crate::resilience::remaining_rpc_deadline() {
        Some(rem) if rem.is_zero() => {
            return Err(tonic::Status::deadline_exceeded(
                "request deadline exceeded",
            ));
        }
        Some(rem) => match tokio::time::timeout(rem, handle).await {
            Ok(res) => res,
            Err(_) => {
                return Err(tonic::Status::deadline_exceeded(
                    "request deadline exceeded",
                ));
            }
        },
        None => handle.await,
    };
    match join_res {
        Ok(res) => res,
        Err(join_err) => {
            crate::resilience::handle_join_error(
                "spill file creation task",
                join_err,
                metrics.as_ref(),
            );
            Err(tonic::Status::internal("internal server error"))
        }
    }
}

async fn compute_git_blob_hash_from_file(
    path: PathBuf,
    total_size: u64,
) -> Result<Vec<u8>, tonic::Status> {
    let deadline = crate::resilience::current_rpc_deadline();
    let metrics = crate::resilience::current_rpc_metrics();
    if crate::resilience::remaining_rpc_deadline().is_some_and(|r| r.is_zero()) {
        return Err(tonic::Status::deadline_exceeded(
            "request deadline exceeded",
        ));
    }
    let dispatch = tracing::dispatcher::get_default(Clone::clone);
    let span = tracing::Span::current();
    let handle = tokio::task::spawn_blocking(move || {
        use std::io::Read as _;

        let _dispatch = tracing::dispatcher::set_default(&dispatch);
        let _entered = span.enter();
        if deadline.is_some_and(|d| d <= std::time::Instant::now()) {
            return Err(tonic::Status::deadline_exceeded(
                "request deadline exceeded",
            ));
        }
        let mut file = std::fs::File::open(&path).map_err(|e| {
            error!(error = %e, "Failed to open spilled upload file");
            tonic::Status::internal("internal server error")
        })?;
        let mut hasher = gix::hash::hasher(gix::hash::Kind::Sha1);
        hasher.update(format!("blob {total_size}\0").as_bytes());
        let mut buf = vec![0u8; jj_server_common::FILE_STREAM_CHUNK_SIZE];
        let mut hashed = 0u64;
        loop {
            if deadline.is_some_and(|d| d <= std::time::Instant::now()) {
                return Err(tonic::Status::deadline_exceeded(
                    "request deadline exceeded",
                ));
            }
            let n = file.read(&mut buf).map_err(|e| {
                error!(error = %e, "Failed to read spilled upload file");
                tonic::Status::internal("internal server error")
            })?;
            if n == 0 {
                break;
            }
            hashed = hashed.saturating_add(n as u64);
            hasher.update(&buf[..n]);
        }
        if hashed != total_size {
            error!(
                hashed,
                expected = total_size,
                "Spilled upload file length mismatch"
            );
            return Err(tonic::Status::internal("internal server error"));
        }
        hasher
            .try_finalize()
            .map(|id| id.as_bytes().to_vec())
            .map_err(|e| {
                tonic::Status::invalid_argument(format!("SHA-1 digest computation error: {e}"))
            })
    });
    let join_res = match crate::resilience::remaining_rpc_deadline() {
        Some(rem) if rem.is_zero() => {
            return Err(tonic::Status::deadline_exceeded(
                "request deadline exceeded",
            ));
        }
        Some(rem) => match tokio::time::timeout(rem, handle).await {
            Ok(res) => res,
            Err(_) => {
                return Err(tonic::Status::deadline_exceeded(
                    "request deadline exceeded",
                ));
            }
        },
        None => handle.await,
    };
    match join_res {
        Ok(res) => res,
        Err(join_err) => {
            crate::resilience::handle_join_error(
                "spilled upload hash task",
                join_err,
                metrics.as_ref(),
            );
            Err(tonic::Status::internal("internal server error"))
        }
    }
}

/// Stream adapter forwarding [`CompositeStore::get_file_range_stream`] chunks directly into
/// `ReadFile` responses without an intermediate `tokio::spawn` bridge task.
#[derive(Debug)]
pub struct ReadFileChunkStream {
    rx: tokio::sync::mpsc::Receiver<crate::store::StoreResult<Bytes>>,
}

impl futures::Stream for ReadFileChunkStream {
    type Item = Result<ReadFileResponse, tonic::Status>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        match self.rx.poll_recv(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(None) => Poll::Ready(None),
            Poll::Ready(Some(Ok(chunk))) => Poll::Ready(Some(Ok(ReadFileResponse {
                chunk: Vec::from(chunk),
            }))),
            Poll::Ready(Some(Err(err))) => Poll::Ready(Some(Err(tonic::Status::from(err)))),
        }
    }
}

impl JjServerBackendService {
    #[cfg(test)]
    pub(crate) async fn resolve_change_prefix_with_walk_limit(
        &self,
        req: ResolveChangePrefixRequest,
        max_walk_commits: usize,
    ) -> Result<ResolveChangePrefixResponse, tonic::Status> {
        let store = self.authorizer.authorize_read_identity(None);
        self.resolve_change_prefix_with_store_and_walk_limit(&store, req, max_walk_commits)
            .await
    }

    async fn resolve_change_prefix_with_store_and_walk_limit(
        &self,
        store: &AuthorizedStore<'_, ReadAccess>,
        req: ResolveChangePrefixRequest,
        max_walk_commits: usize,
    ) -> Result<ResolveChangePrefixResponse, tonic::Status> {
        const DEFAULT_CHANGE_PREFIX_CAP: usize = 256;
        const MAX_CHANGE_PREFIX_CAP: usize = 1024;

        validate_identifier(&req.project_id, "project_id")?;
        if req.repo_id.is_none() && req.visible_head_ids.is_empty() {
            return Err(tonic::Status::invalid_argument(
                "ResolveChangePrefix requires repo_id or visible_head_ids; project-wide change-ID scans are not supported",
            ));
        }

        let hex_prefix = normalize_change_id_prefix_to_hex(&req.prefix)?;
        let bounds = hex_prefix_byte_bounds(&hex_prefix, jj_server_common::CHANGE_ID_LENGTH)?;

        let (effective_project_id, start_roots) = if !req.visible_head_ids.is_empty() {
            for cid in &req.visible_head_ids {
                validate_digest_len(cid, jj_server_common::COMMIT_ID_LENGTH, "visible_head_ids")?;
            }
            let effective_project_id = if let Some(rid) = req.repo_id {
                validate_identifier(&rid, "repo_id")?;
                let repo_project_id = store
                    .resolve_repo_project(&rid, "resolving change prefixes")
                    .await?;
                if repo_project_id != req.project_id {
                    store
                        .verify_repo_project(&rid, &req.project_id, "resolving change prefixes")
                        .await?;
                }
                req.project_id.clone()
            } else {
                store
                    .resolve_project_namespace(&req.project_id, "resolving change prefixes")
                    .await?
            };
            (effective_project_id, req.visible_head_ids)
        } else {
            let rid = req
                .repo_id
                .expect("checked repo_id.is_some() when visible_head_ids is empty");
            validate_identifier(&rid, "repo_id")?;
            let (repo_project_id, op_heads) = store.get_repo_project_and_op_heads(&rid).await?;
            if repo_project_id != req.project_id {
                return Err(tonic::Status::failed_precondition(format!(
                    "repository '{rid}' belongs to project '{repo_project_id}', not '{}'",
                    req.project_id
                )));
            }

            let mut view_ids = Vec::with_capacity(op_heads.len());
            let mut seen_views = HashSet::new();
            for op_id in op_heads {
                if op_id.len() != jj_server_common::OPERATION_ID_LENGTH {
                    return Err(StoreError::Corruption(format!(
                        "stored op_head in repo '{rid}' must be {} bytes (got {} bytes)",
                        jj_server_common::OPERATION_ID_LENGTH,
                        op_id.len()
                    ))
                    .into());
                }
                let view_id = if op_id.as_slice() == jj_server_common::ROOT_OPERATION_ID_BYTES {
                    jj_server_common::ROOT_VIEW_ID_BYTES.to_vec()
                } else {
                    let op = store
                        .get_operation_in_repo(&rid, &op_id)
                        .await?
                        .ok_or_else(|| {
                            tonic::Status::not_found(format!(
                                "operation {} not found in repo '{rid}'",
                                hex::encode(&op_id)
                            ))
                        })?;
                    if op.view_id.len() != jj_server_common::VIEW_ID_LENGTH {
                        return Err(StoreError::Corruption(format!(
                            "stored operation {} view_id must be {} bytes (got {} bytes)",
                            hex::encode(&op_id),
                            jj_server_common::VIEW_ID_LENGTH,
                            op.view_id.len()
                        ))
                        .into());
                    }
                    op.view_id
                };
                if seen_views.insert(view_id.clone()) {
                    view_ids.push(view_id);
                }
            }

            let mut roots = Vec::new();
            for view_id in view_ids {
                if view_id.as_slice() == jj_server_common::ROOT_VIEW_ID_BYTES {
                    roots.push(jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec());
                    continue;
                }
                let view = store
                    .get_view_in_repo(&rid, &view_id)
                    .await?
                    .ok_or_else(|| {
                        tonic::Status::not_found(format!(
                            "view {} not found in repo '{rid}'",
                            hex::encode(&view_id)
                        ))
                    })?;
                for cid in view.head_ids {
                    if cid.len() != jj_server_common::COMMIT_ID_LENGTH {
                        return Err(StoreError::Corruption(format!(
                            "stored view {} head_ids entry must be {} bytes (got {} bytes)",
                            hex::encode(&view_id),
                            jj_server_common::COMMIT_ID_LENGTH,
                            cid.len()
                        ))
                        .into());
                    }
                    roots.push(cid);
                }
                let mut wc_entries: Vec<(String, Vec<u8>)> =
                    view.wc_commit_ids.into_iter().collect();
                wc_entries.sort_by(|a, b| a.0.cmp(&b.0));
                for (_, cid) in wc_entries {
                    if cid.len() != jj_server_common::COMMIT_ID_LENGTH {
                        return Err(StoreError::Corruption(format!(
                            "stored view {} wc_commit_ids entry must be {} bytes (got {} bytes)",
                            hex::encode(&view_id),
                            jj_server_common::COMMIT_ID_LENGTH,
                            cid.len()
                        ))
                        .into());
                    }
                    roots.push(cid);
                }
            }
            (repo_project_id, roots)
        };

        let Some((min_id, max_id)) = bounds else {
            return Ok(ResolveChangePrefixResponse {
                status: ObjectPrefixStatus::ObjectPrefixNoMatch as i32,
                matched_change_id: Vec::new(),
                commit_ids: Vec::new(),
                truncated: false,
            });
        };

        let cap = if req.max_results == 0 {
            DEFAULT_CHANGE_PREFIX_CAP
        } else {
            (req.max_results as usize).min(MAX_CHANGE_PREFIX_CAP)
        };

        let mut queue = VecDeque::with_capacity(start_roots.len());
        let mut seen = HashSet::with_capacity(start_roots.len());
        for root in start_roots {
            if seen.insert(root.clone()) {
                queue.push_back(root);
            }
        }

        let mut visited_count = 0usize;
        let mut walk_truncated = false;
        let mut results_truncated = false;
        let mut matched_change_id: Option<Vec<u8>> = None;
        let mut matched_commit_ids: Vec<Vec<u8>> = Vec::new();
        let mut ambiguous = false;

        while let Some(commit_id) = queue.pop_front() {
            if visited_count >= max_walk_commits {
                walk_truncated = true;
                break;
            }
            visited_count += 1;

            let (change_id, parent_ids) = if commit_id.as_slice()
                == jj_server_common::ROOT_COMMIT_ID_BYTES
            {
                (jj_server_common::ROOT_CHANGE_ID_BYTES.to_vec(), Vec::new())
            } else {
                let commit = store
                    .get_commit_in_project(&effective_project_id, &commit_id)
                    .await?
                    .ok_or_else(|| {
                        tonic::Status::not_found(format!(
                            "commit {} not found in project '{effective_project_id}'",
                            hex::encode(&commit_id)
                        ))
                    })?;
                if commit.change_id.len() != jj_server_common::CHANGE_ID_LENGTH {
                    return Err(StoreError::Corruption(format!(
                        "stored commit {} change_id must be {} bytes (got {} bytes)",
                        hex::encode(&commit_id),
                        jj_server_common::CHANGE_ID_LENGTH,
                        commit.change_id.len()
                    ))
                    .into());
                }
                for pid in &commit.parent_commit_ids {
                    if pid.len() != jj_server_common::COMMIT_ID_LENGTH {
                        return Err(StoreError::Corruption(format!(
                            "stored commit {} parent_commit_ids entry must be {} bytes (got {} bytes)",
                            hex::encode(&commit_id),
                            jj_server_common::COMMIT_ID_LENGTH,
                            pid.len()
                        ))
                        .into());
                    }
                }
                (commit.change_id, commit.parent_commit_ids)
            };

            if change_id.as_slice() >= min_id.as_slice()
                && change_id.as_slice() <= max_id.as_slice()
            {
                match &matched_change_id {
                    None => {
                        matched_change_id = Some(change_id);
                        if matched_commit_ids.len() < cap {
                            matched_commit_ids.push(commit_id);
                        } else {
                            results_truncated = true;
                        }
                    }
                    Some(existing) if existing == &change_id => {
                        if matched_commit_ids.len() < cap {
                            matched_commit_ids.push(commit_id);
                        } else {
                            results_truncated = true;
                        }
                    }
                    Some(_) => {
                        ambiguous = true;
                        break;
                    }
                }
            }

            for parent_id in parent_ids {
                if seen.insert(parent_id.clone()) {
                    queue.push_back(parent_id);
                }
            }
        }

        let (status, matched_change_id, mut commit_ids, truncated) = if ambiguous {
            (
                ObjectPrefixStatus::ObjectPrefixAmbiguousMatch,
                Vec::new(),
                Vec::new(),
                false,
            )
        } else if let Some(change_id) = matched_change_id {
            (
                ObjectPrefixStatus::ObjectPrefixSingleMatch,
                change_id,
                matched_commit_ids,
                walk_truncated || results_truncated,
            )
        } else {
            (
                ObjectPrefixStatus::ObjectPrefixNoMatch,
                Vec::new(),
                Vec::new(),
                walk_truncated,
            )
        };
        commit_ids.sort();
        Ok(ResolveChangePrefixResponse {
            status: status as i32,
            matched_change_id,
            commit_ids,
            truncated,
        })
    }
}

#[tonic::async_trait]
impl BackendService for JjServerBackendService {
    async fn register_project(
        &self,
        request: tonic::Request<RegisterProjectRequest>,
    ) -> Result<tonic::Response<RegisterProjectResponse>, tonic::Status> {
        let store = self.authorizer.authorize_write(&request)?;
        let req = request.into_inner();
        let project_id = match req.project_id {
            Some(raw) => {
                validate_identifier(&raw, "project_id")?;
                raw
            }
            None => uuid::Uuid::new_v4().to_string(),
        };
        let clean_name = normalize_optional_name(req.name.as_deref(), "name")?;
        info!("Registering project: {}", project_id);
        store.register_project(&project_id, clean_name).await?;
        Ok(tonic::Response::new(RegisterProjectResponse { project_id }))
    }

    async fn register_repository(
        &self,
        request: tonic::Request<RegisterRepositoryRequest>,
    ) -> Result<tonic::Response<RegisterRepositoryResponse>, tonic::Status> {
        let store = self.authorizer.authorize_write(&request)?;
        let req = request.into_inner();
        match HashAlgorithm::try_from(req.hash_algorithm) {
            Ok(HashAlgorithm::Unspecified | HashAlgorithm::Sha1) => {}
            Ok(HashAlgorithm::Sha256) => {
                return Err(tonic::Status::unimplemented(
                    "SHA-256 repositories are not yet implemented; only SHA-1 is supported",
                ));
            }
            Err(_) => {
                return Err(tonic::Status::invalid_argument(format!(
                    "unknown hash_algorithm value: {}",
                    req.hash_algorithm
                )));
            }
        }
        if let Some(raw) = req.repo_id.as_deref() {
            validate_identifier(raw, "repo_id")?;
        }
        let repo_id = store.resolve_registration_repo_id(req.repo_id)?;
        let requested_project = if req.project_id.is_empty() {
            None
        } else {
            validate_identifier(&req.project_id, "project_id")?;
            Some(req.project_id.as_str())
        };
        let clean_name = normalize_optional_name(req.name.as_deref(), "name")?;
        info!(
            "Registering repository: {} (requested project: {:?})",
            repo_id, requested_project
        );
        let project_id = store
            .register_repo_in_project(&repo_id, requested_project, clean_name)
            .await?;
        Ok(tonic::Response::new(RegisterRepositoryResponse {
            repo_id,
            project_id,
        }))
    }

    async fn delete_repository(
        &self,
        request: tonic::Request<DeleteRepositoryRequest>,
    ) -> Result<tonic::Response<DeleteRepositoryResponse>, tonic::Status> {
        let store = self.authorizer.authorize_write(&request)?;
        let remote_addr = request
            .remote_addr()
            .map_or_else(|| "unknown".to_string(), |addr| addr.to_string());
        let caller = store.caller_identity();
        let caller_kind = caller.map_or("unauthenticated", |c| c.kind.as_str());
        let caller_subject = caller.map(|c| c.subject.as_str());
        let caller_uid = caller.and_then(|c| c.actor_uid.as_deref());
        let req = request.into_inner();
        validate_identifier(&req.repo_id, "repo_id")?;
        let expected_project_id = match req.project_id.as_deref() {
            Some(raw) => {
                validate_identifier(raw, "project_id")?;
                Some(raw)
            }
            None => None,
        };
        let delete_result: Result<
            (bool, Option<tokio::sync::OwnedMutexGuard<()>>, Vec<String>),
            tonic::Status,
        > = async {
            store.ensure_repo_write_authorized(&req.repo_id)?;
            if let Some(pid) = expected_project_id {
                store.check_project_access(pid)?;
            }
            let (delete_guard, candidate_projects) =
                if let Some(cleanup) = &self.workspace_repo_cleanup {
                    let pre_lock_project = match store
                        .resolve_repo_project(&req.repo_id, "deleting a repository")
                        .await
                    {
                        Ok(pid) => Some(pid),
                        Err(StoreError::RepoNotFound { .. }) => None,
                        Err(err) => return Err(err.into()),
                    };
                    let guard = cleanup.lock_repo_for_delete(&req.repo_id).await?;
                    let post_lock_project = match store
                        .resolve_repo_project(&req.repo_id, "deleting a repository")
                        .await
                    {
                        Ok(pid) => Some(pid),
                        Err(StoreError::RepoNotFound { .. }) => None,
                        Err(err) => return Err(err.into()),
                    };
                    let mut candidates = Vec::new();
                    for pid in post_lock_project
                        .into_iter()
                        .chain(pre_lock_project)
                        .chain(expected_project_id.map(str::to_string))
                    {
                        if !candidates.iter().any(|p| p == &pid) {
                            candidates.push(pid);
                        }
                    }
                    (Some(guard), candidates)
                } else {
                    (None, Vec::new())
                };
            let existed = store
                .delete_repository(&req.repo_id, expected_project_id)
                .await?;
            Ok((existed, delete_guard, candidate_projects))
        }
        .await;
        let (existed, delete_guard, candidate_projects) = match delete_result {
            Ok(res) => res,
            Err(status) => {
                if status.code() == tonic::Code::FailedPrecondition
                    && let (Some(cleanup), Some(expected)) =
                        (&self.workspace_repo_cleanup, expected_project_id)
                {
                    cleanup.invalidate_repo_project_cache(&req.repo_id, expected);
                }
                tracing::warn!(
                    target: "audit",
                    event = "delete_repository_rejected",
                    repo_id = %req.repo_id,
                    project_id = ?expected_project_id,
                    remote_addr = %remote_addr,
                    caller_kind = caller_kind,
                    caller_subject = ?caller_subject,
                    caller_uid = ?caller_uid,
                    code = ?status.code(),
                    error = %status.message(),
                    "Repository deletion rejected"
                );
                return Err(status);
            }
        };
        if let (Some(cleanup), Some(guard)) = (&self.workspace_repo_cleanup, delete_guard.as_ref())
        {
            cleanup
                .cleanup_deleted_repo_locked(
                    guard,
                    &req.repo_id,
                    existed,
                    expected_project_id,
                    &candidate_projects,
                )
                .await;
        }
        if existed {
            self.metrics.record_repository_deleted(&req.repo_id);
        }
        drop(delete_guard);
        tracing::warn!(
            target: "audit",
            event = "delete_repository",
            repo_id = %req.repo_id,
            project_id = ?expected_project_id,
            remote_addr = %remote_addr,
            caller_kind = caller_kind,
            caller_subject = ?caller_subject,
            caller_uid = ?caller_uid,
            existed = existed,
            "Repository deleted"
        );
        Ok(tonic::Response::new(DeleteRepositoryResponse { existed }))
    }

    async fn read_commit(
        &self,
        request: tonic::Request<ReadCommitRequest>,
    ) -> Result<tonic::Response<ReadCommitResponse>, tonic::Status> {
        let store = self.authorizer.authorize_read(&request);
        let req = request.into_inner();
        validate_identifier(&req.project_id, "project_id")?;
        validate_digest_len(
            &req.commit_id,
            jj_server_common::COMMIT_ID_LENGTH,
            "commit_id",
        )?;
        let commit = match store.get_commit(&req.project_id, &req.commit_id).await {
            Ok(commit) => commit,
            Err(StoreError::ObjectNotFound { .. })
                if req.commit_id.as_slice() == jj_server_common::ROOT_COMMIT_ID_BYTES =>
            {
                Commit {
                    commit_id: jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec(),
                    change_id: jj_server_common::ROOT_CHANGE_ID_BYTES.to_vec(),
                    parent_commit_ids: Vec::new(),
                    root_tree_id: vec![jj_server_common::EMPTY_TREE_ID_BYTES.to_vec()],
                    description: String::new(),
                    author: Some(Signature {
                        name: String::new(),
                        email: String::new(),
                        timestamp: Some(Timestamp {
                            millis_since_epoch: 0,
                            tz_offset: 0,
                        }),
                    }),
                    committer: Some(Signature {
                        name: String::new(),
                        email: String::new(),
                        timestamp: Some(Timestamp {
                            millis_since_epoch: 0,
                            tz_offset: 0,
                        }),
                    }),
                    predecessors: Vec::new(),
                    conflict_labels: Vec::new(),
                    secure_sig: None,
                    raw_git_commit: Vec::new(),
                    external_ids: Default::default(),
                }
            }
            Err(e) => return Err(e.into()),
        };
        Ok(tonic::Response::new(ReadCommitResponse {
            commit: Some(commit),
        }))
    }

    async fn write_commit(
        &self,
        request: tonic::Request<WriteCommitRequest>,
    ) -> Result<tonic::Response<WriteCommitResponse>, tonic::Status> {
        let store = self.authorizer.authorize_write(&request)?;
        let req = request.into_inner();
        validate_identifier(&req.project_id, "project_id")?;
        let mut commit = req.commit.ok_or_else(|| {
            tonic::Status::invalid_argument("request should have contained commit data")
        })?;
        if commit.parent_commit_ids.len() > 1
            && commit
                .parent_commit_ids
                .iter()
                .any(|p| p.as_slice() == jj_server_common::ROOT_COMMIT_ID_BYTES)
        {
            return Err(tonic::Status::invalid_argument(
                "The JJ Server backend does not support creating merge commits with the root commit as one of the parents.",
            ));
        }

        let commit_id = store.put_commit(&req.project_id, &mut commit).await?;
        self.metrics.record_commit();
        Ok(tonic::Response::new(WriteCommitResponse { commit_id }))
    }

    async fn list_commits(
        &self,
        request: tonic::Request<ListCommitsRequest>,
    ) -> Result<tonic::Response<ListCommitsResponse>, tonic::Status> {
        let store = self.authorizer.authorize_read(&request);
        let req = request.into_inner();
        validate_identifier(&req.project_id, "project_id")?;
        let (commit_ids, next_page_token, sync_token) = store
            .list_commits_with_sync(
                &req.project_id,
                &req.page_token,
                req.page_size,
                &req.since_token,
            )
            .await?;
        Ok(tonic::Response::new(ListCommitsResponse {
            commit_ids,
            next_page_token,
            sync_token,
        }))
    }

    async fn resolve_commit_prefix(
        &self,
        request: tonic::Request<ResolveCommitPrefixRequest>,
    ) -> Result<tonic::Response<ResolveCommitPrefixResponse>, tonic::Status> {
        let store = self.authorizer.authorize_read(&request);
        let req = request.into_inner();
        validate_identifier(&req.project_id, "project_id")?;
        let resolution = store
            .resolve_commit_prefix(&req.project_id, &req.hex_prefix)
            .await?;
        let (status, matched_commit_id) = match resolution {
            IdPrefixResolution::NoMatch => (ObjectPrefixStatus::ObjectPrefixNoMatch, Vec::new()),
            IdPrefixResolution::SingleMatch(id) => {
                (ObjectPrefixStatus::ObjectPrefixSingleMatch, id)
            }
            IdPrefixResolution::AmbiguousMatch => {
                (ObjectPrefixStatus::ObjectPrefixAmbiguousMatch, Vec::new())
            }
        };
        Ok(tonic::Response::new(ResolveCommitPrefixResponse {
            status: status as i32,
            matched_commit_id,
        }))
    }

    async fn resolve_change_prefix(
        &self,
        request: tonic::Request<ResolveChangePrefixRequest>,
    ) -> Result<tonic::Response<ResolveChangePrefixResponse>, tonic::Status> {
        let store = self.authorizer.authorize_read(&request);
        let resp = self
            .resolve_change_prefix_with_store_and_walk_limit(
                &store,
                request.into_inner(),
                MAX_ANCESTRY_WALK_COMMITS,
            )
            .await?;
        Ok(tonic::Response::new(resp))
    }

    async fn read_tree(
        &self,
        request: tonic::Request<ReadTreeRequest>,
    ) -> Result<tonic::Response<ReadTreeResponse>, tonic::Status> {
        let store = self.authorizer.authorize_read(&request);
        let req = request.into_inner();
        validate_identifier(&req.project_id, "project_id")?;
        validate_digest_len(&req.tree_id, jj_server_common::TREE_ID_LENGTH, "tree_id")?;
        validate_optional_path(&req.path)?;
        let (entries, next_page_token) = store
            .get_tree_page(
                &req.project_id,
                &req.tree_id,
                &req.page_token,
                req.page_size,
            )
            .await?;
        Ok(tonic::Response::new(ReadTreeResponse {
            tree_id: req.tree_id,
            entries,
            next_page_token,
        }))
    }

    async fn write_tree(
        &self,
        request: tonic::Request<WriteTreeRequest>,
    ) -> Result<tonic::Response<WriteTreeResponse>, tonic::Status> {
        let store = self.authorizer.authorize_write(&request)?;
        let req = request.into_inner();
        validate_identifier(&req.project_id, "project_id")?;
        validate_optional_path(&req.path)?;
        let tree_id =
            compute_git_tree_hash(&req.entries).map_err(tonic::Status::invalid_argument)?;
        store
            .put_tree(&req.project_id, &tree_id, &req.entries)
            .await?;
        Ok(tonic::Response::new(WriteTreeResponse { tree_id }))
    }

    type ReadFileStream = ReadFileChunkStream;

    async fn read_file(
        &self,
        request: tonic::Request<ReadFileRequest>,
    ) -> Result<tonic::Response<Self::ReadFileStream>, tonic::Status> {
        let store = self.authorizer.authorize_read(&request);
        let req = request.into_inner();
        validate_identifier(&req.project_id, "project_id")?;
        validate_digest_len(&req.file_id, jj_server_common::FILE_ID_LENGTH, "file_id")?;
        validate_optional_path(&req.path)?;
        let max_bytes = (req.max_bytes > 0).then_some(req.max_bytes);
        let chunk_rx = store
            .get_file_range_stream(&req.project_id, &req.file_id, req.offset, max_bytes)
            .await?;

        Ok(tonic::Response::new(ReadFileChunkStream { rx: chunk_rx }))
    }

    async fn write_file(
        &self,
        request: tonic::Request<WriteFileRequest>,
    ) -> Result<tonic::Response<WriteFileResponse>, tonic::Status> {
        let store = self.authorizer.authorize_write(&request)?;
        let req = request.into_inner();
        validate_identifier(&req.project_id, "project_id")?;
        validate_optional_path(&req.path)?;
        let max_file_bytes = self.max_file_bytes(&store);
        if req.content.len() as u64 > max_file_bytes {
            return Err(tonic::Status::resource_exhausted(format!(
                "WriteFile payload size {} exceeds maximum allowed size of {max_file_bytes} bytes",
                req.content.len()
            )));
        }
        let file_id =
            try_compute_git_blob_hash(&req.content).map_err(tonic::Status::invalid_argument)?;
        store
            .put_file(&req.project_id, &file_id, Bytes::from(req.content))
            .await?;
        Ok(tonic::Response::new(WriteFileResponse { file_id }))
    }

    async fn write_file_stream(
        &self,
        request: tonic::Request<tonic::Streaming<WriteFileChunk>>,
    ) -> Result<tonic::Response<WriteFileResponse>, tonic::Status> {
        let store = self.authorizer.authorize_write(&request)?;
        let max_file_bytes = self.max_file_bytes(&store);
        let max_in_memory_bytes = self.max_in_memory_stream_bytes(&store);
        let mut stream = request.into_inner();
        let mut project_id: Option<String> = None;
        let mut file_path = String::new();
        let mut declared_total_size: Option<u64> = None;
        let mut expected_file_id: Option<Vec<u8>> = None;
        let mut streaming_hasher: Option<gix::hash::Hasher> = None;
        let mut total_bytes: u64 = 0;
        let mut staging = StreamStaging::Memory {
            buf: BytesMut::new(),
            permit: None,
        };

        while let Some(frame) = stream.next().await {
            let frame = frame?;
            match &project_id {
                None => {
                    validate_identifier(&frame.project_id, "project_id")?;
                    validate_optional_path(&frame.path)?;
                    if let Some(total) = frame.total_size {
                        if total > max_file_bytes {
                            return Err(tonic::Status::resource_exhausted(format!(
                                "WriteFileStream total_size {total} exceeds maximum allowed size of {max_file_bytes} bytes"
                            )));
                        }
                        self.check_spill_budget_capacity(total, total > max_in_memory_bytes)?;
                        let mut h = gix::hash::hasher(gix::hash::Kind::Sha1);
                        h.update(format!("blob {total}\0").as_bytes());
                        streaming_hasher = Some(h);
                        declared_total_size = Some(total);
                    }
                    if let Some(exp_id) = frame.expected_file_id {
                        if exp_id.len() != jj_server_common::FILE_ID_LENGTH {
                            return Err(tonic::Status::invalid_argument(format!(
                                "WriteFileChunk expected_file_id must be {} bytes (got {} bytes)",
                                jj_server_common::FILE_ID_LENGTH,
                                exp_id.len()
                            )));
                        }
                        expected_file_id = Some(exp_id);
                    }
                    store
                        .resolve_project_namespace(&frame.project_id, "writing files")
                        .await?;
                    project_id = Some(frame.project_id);
                    file_path = frame.path;
                }
                Some(expected) => {
                    if !frame.project_id.is_empty() && &frame.project_id != expected {
                        return Err(tonic::Status::invalid_argument(
                            "WriteFileChunk project_id changed mid-stream",
                        ));
                    }
                    if !frame.path.is_empty() && frame.path != file_path {
                        return Err(tonic::Status::invalid_argument(
                            "WriteFileChunk path changed mid-stream",
                        ));
                    }
                    if frame.total_size.is_some() || frame.expected_file_id.is_some() {
                        return Err(tonic::Status::invalid_argument(
                            "WriteFileChunk total_size and expected_file_id may only be set on the first chunk",
                        ));
                    }
                    if frame.chunk.is_empty() {
                        return Err(tonic::Status::invalid_argument(
                            "WriteFileChunk chunk must not be empty after the first frame",
                        ));
                    }
                }
            }
            let next_len = total_bytes.saturating_add(frame.chunk.len() as u64);
            if next_len > max_file_bytes {
                return Err(tonic::Status::resource_exhausted(format!(
                    "WriteFileStream exceeds maximum allowed size of {max_file_bytes} bytes"
                )));
            }
            if let Some(total) = declared_total_size
                && next_len > total
            {
                return Err(tonic::Status::invalid_argument(format!(
                    "WriteFileStream received {next_len} bytes, exceeding declared total_size {total}"
                )));
            }
            if let Some(ref mut h) = streaming_hasher {
                h.update(&frame.chunk);
            }
            if !frame.chunk.is_empty() {
                // Reserve spill permits incrementally as bytes actually arrive rather than
                // holding the full declared `total_size` up front, so stalled streams cannot
                // pin the server-wide spill budget.
                let must_spill = declared_total_size
                    .is_some_and(|total| total > max_in_memory_bytes)
                    || next_len > max_in_memory_bytes;
                match &mut staging {
                    StreamStaging::Memory { buf, permit } => {
                        let fits_threshold = !must_spill
                            && buf.len().saturating_add(frame.chunk.len())
                                <= self.write_stream_spill_threshold;
                        let acquired = if fits_threshold {
                            store.try_acquire_stream_memory_permit(frame.chunk.len())
                        } else {
                            None
                        };
                        if let Some(p) = acquired {
                            match permit {
                                Some(existing) => existing.merge(p),
                                None => *permit = Some(p),
                            }
                            buf.extend_from_slice(&frame.chunk);
                        } else {
                            let bytes_to_spill =
                                (buf.len() as u64).saturating_add(frame.chunk.len() as u64);
                            self.check_spill_budget_capacity(bytes_to_spill, must_spill)?;
                            let permits = spill_permits_for_bytes(
                                bytes_to_spill,
                                self.max_spill_budget_bytes(),
                            )?;
                            let spill_permit = self.try_acquire_spill_permits(permits)?;
                            let mut disk =
                                create_spill_file(self.spill_dir.clone(), spill_permit).await?;
                            if !buf.is_empty() {
                                disk.write_all(buf).await.map_err(|e| {
                                    error!(error = %e, "Failed to spill upload buffer to disk");
                                    tonic::Status::internal("internal server error")
                                })?;
                            }
                            disk.write_all(&frame.chunk).await.map_err(|e| {
                                error!(error = %e, "Failed to write upload chunk to spill file");
                                tonic::Status::internal("internal server error")
                            })?;
                            disk.spilled_bytes = bytes_to_spill;
                            // Replacing `staging` drops both `buf` and the held memory permit
                            // immediately so memory returns to the global budget.
                            staging = StreamStaging::Disk(disk);
                        }
                    }
                    StreamStaging::Disk(disk) => {
                        let next_spilled_bytes =
                            disk.spilled_bytes.saturating_add(frame.chunk.len() as u64);
                        self.check_spill_budget_capacity(next_spilled_bytes, must_spill)?;
                        let target_permits = spill_permits_for_bytes(
                            next_spilled_bytes,
                            self.max_spill_budget_bytes(),
                        )?;
                        let held_permits =
                            u32::try_from(disk.spill_permit.num_permits()).unwrap_or(u32::MAX);
                        if let Some(delta) = target_permits
                            .checked_sub(held_permits)
                            .filter(|&delta| delta > 0)
                        {
                            let extra = self.try_acquire_spill_permits(delta)?;
                            disk.spill_permit.merge(extra);
                        }
                        disk.write_all(&frame.chunk).await.map_err(|e| {
                            error!(error = %e, "Failed to write upload chunk to spill file");
                            tonic::Status::internal("internal server error")
                        })?;
                        disk.spilled_bytes = next_spilled_bytes;
                    }
                }
            }
            total_bytes = next_len;
        }

        let project_id = project_id.ok_or_else(|| {
            tonic::Status::invalid_argument("WriteFileStream requires at least one chunk frame")
        })?;
        if let Some(total) = declared_total_size
            && total_bytes != total
        {
            return Err(tonic::Status::invalid_argument(format!(
                "WriteFileStream truncated: declared total_size {total} bytes, received {total_bytes} bytes"
            )));
        }

        match staging {
            StreamStaging::Memory { buf, permit } => {
                let content = buf.freeze();
                let file_id = match streaming_hasher {
                    Some(h) => h
                        .try_finalize()
                        .map_err(|e| {
                            tonic::Status::invalid_argument(format!(
                                "SHA-1 digest computation error: {e}"
                            ))
                        })?
                        .as_bytes()
                        .to_vec(),
                    None => try_compute_git_blob_hash(&content)
                        .map_err(tonic::Status::invalid_argument)?,
                };
                if let Some(exp_id) = expected_file_id
                    && exp_id != file_id
                {
                    return Err(tonic::Status::invalid_argument(format!(
                        "WriteFileStream expected_file_id {} did not match computed {}",
                        hex::encode(exp_id),
                        hex::encode(&file_id)
                    )));
                }
                store.put_file(&project_id, &file_id, content).await?;
                drop(permit);
                Ok(tonic::Response::new(WriteFileResponse { file_id }))
            }
            StreamStaging::Disk(mut disk) => {
                disk.flush_and_close().await?;
                let file_id = match streaming_hasher {
                    Some(h) => h
                        .try_finalize()
                        .map_err(|e| {
                            tonic::Status::invalid_argument(format!(
                                "SHA-1 digest computation error: {e}"
                            ))
                        })?
                        .as_bytes()
                        .to_vec(),
                    None => {
                        compute_git_blob_hash_from_file(disk.path().to_path_buf(), total_bytes)
                            .await?
                    }
                };
                if let Some(exp_id) = expected_file_id
                    && exp_id != file_id
                {
                    return Err(tonic::Status::invalid_argument(format!(
                        "WriteFileStream expected_file_id {} did not match computed {}",
                        hex::encode(exp_id),
                        hex::encode(&file_id)
                    )));
                }
                store
                    .put_file_from_temp_file(&project_id, &file_id, disk.path(), total_bytes)
                    .await?;
                drop(disk);
                Ok(tonic::Response::new(WriteFileResponse { file_id }))
            }
        }
    }

    async fn read_symlink(
        &self,
        request: tonic::Request<ReadSymlinkRequest>,
    ) -> Result<tonic::Response<ReadSymlinkResponse>, tonic::Status> {
        let store = self.authorizer.authorize_read(&request);
        let req = request.into_inner();
        validate_identifier(&req.project_id, "project_id")?;
        validate_digest_len(
            &req.symlink_id,
            jj_server_common::SYMLINK_ID_LENGTH,
            "symlink_id",
        )?;
        validate_optional_path(&req.path)?;
        let target = store.get_symlink(&req.project_id, &req.symlink_id).await?;
        Ok(tonic::Response::new(ReadSymlinkResponse { target }))
    }

    async fn write_symlink(
        &self,
        request: tonic::Request<WriteSymlinkRequest>,
    ) -> Result<tonic::Response<WriteSymlinkResponse>, tonic::Status> {
        let store = self.authorizer.authorize_write(&request)?;
        let req = request.into_inner();
        validate_identifier(&req.project_id, "project_id")?;
        validate_optional_path(&req.path)?;
        if req.target.as_bytes().contains(&0) {
            return Err(tonic::Status::invalid_argument(
                "symlink target must not contain NUL bytes",
            ));
        }
        let symlink_id = try_compute_git_blob_hash(req.target.as_bytes())
            .map_err(tonic::Status::invalid_argument)?;
        store
            .put_symlink(&req.project_id, &symlink_id, &req.target)
            .await?;
        Ok(tonic::Response::new(WriteSymlinkResponse { symlink_id }))
    }

    async fn write_files(
        &self,
        request: tonic::Request<WriteFilesRequest>,
    ) -> Result<tonic::Response<WriteFilesResponse>, tonic::Status> {
        self.handle_write_files(request).await
    }

    async fn batch_write(
        &self,
        request: tonic::Request<BatchWriteRequest>,
    ) -> Result<tonic::Response<BatchWriteResponse>, tonic::Status> {
        self.handle_batch_write(request).await
    }
}

#[cfg(test)]
mod batch_tests;
#[cfg(test)]
mod tests;
