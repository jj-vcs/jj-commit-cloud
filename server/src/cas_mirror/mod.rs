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

//! Mirrors file blobs into a Bazel Remote Execution API v2 CAS (for example Buildbarn),
//! both asynchronously after blob persistence and synchronously via `Admin.MirrorTree`.
//!
//! # Authority and Crash-Safety Ordering
//! jj-cc-server stays authoritative; the CAS is a cache. Async mirroring enqueues blobs only
//! after `MetadataStore::put_blob_record` commits, and queue-full or CAS failures drop/log
//! without blocking or failing client writes. Only file blobs are pushed (no REAPI `Directory`).
//!
//! # Concurrency and Merge Invariants
//! A bounded byte-and-item queue feeds a pool of background uploaders over a round-robin HTTP/2
//! channel pool, coalescing `< 2 MiB` blobs into `BatchUpdateBlobs` and streaming `>= 2 MiB`
//! via `ByteStream.Write`. A bounded LRU caches `git blob id -> (sha256, size)`.
//!
//! # Cross-Process and RPC Boundaries
//! Optional bearer tokens are re-read from disk on change. `UNAVAILABLE` retries three times.
//! Blobs `>= 256 KiB` are also written to each extra mirror instance for Buildbarn chunk scoping.

#[cfg(test)]
mod tests;

use std::collections::{HashMap, HashSet, VecDeque};
use std::num::NonZeroUsize;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};

use bytes::Bytes;
use cc_common::backend::tree_value;
use cc_common::reapi::build::bazel::remote::execution::v2::content_addressable_storage_client::ContentAddressableStorageClient;
use cc_common::reapi::build::bazel::remote::execution::v2::{
    BatchUpdateBlobsRequest, Digest, FindMissingBlobsRequest, batch_update_blobs_request,
    compressor, digest_function,
};
use cc_common::reapi::google::bytestream::WriteRequest;
use cc_common::reapi::google::bytestream::byte_stream_client::ByteStreamClient;
use futures::StreamExt as _;
use prost::Message as _;
use sha2::{Digest as _, Sha256};
use tokio::runtime::Handle;
use tokio::sync::Semaphore;
use tokio::task::JoinHandle;
use tonic::metadata::{Ascii, MetadataValue};
use tonic::transport::{Channel, ClientTlsConfig, Endpoint};
use tracing::warn;

use crate::store::{BlobRecord, BlobStore, CompositeStore};

/// Buildbarn's default gRPC message cap; blobs at or above it use `ByteStream.Write`.
pub const MAX_INLINE_BLOB_BYTES: usize = 2 * 1024 * 1024;
/// Blobs at or above this size are also written to every extra mirror instance.
pub const LARGE_BLOB_MULTI_INSTANCE_BYTES: usize = 256 * 1024;
/// Chunk size for `ByteStream.Write`.
pub const BYTESTREAM_CHUNK_BYTES: usize = 512 * 1024;
/// Digests per `FindMissingBlobs` call.
pub const FIND_MISSING_CHUNK_SIZE: usize = 1_000;
/// Default background uploader worker count when async CAS mirroring is enabled.
pub const DEFAULT_UPLOADERS: usize = 64;
/// Default byte budget for the bounded background CAS mirror queue (`256 MiB`).
pub const DEFAULT_MAX_QUEUE_BYTES: usize = 256 * 1024 * 1024;
// Headroom under the 2 MiB cap for request framing.
const MAX_COALESCED_BATCH_WIRE_BYTES: usize = MAX_INLINE_BLOB_BYTES - 16 * 1024;
const MAX_BATCH_ITEMS: usize = 64;
const PROTO_ENTRY_OVERHEAD_BYTES: usize = 128;
const CLIENT_MAX_MESSAGE_BYTES: usize = 16 * 1024 * 1024;
const DIGEST_CACHE_ENTRIES: usize = 262_144;
const HASH_CONCURRENCY: usize = 16;
const MAX_QUEUE_ITEMS: usize = 262_144;

/// CAS mirror settings (`--bazel-cas-*` flags).
#[derive(Clone, Debug)]
pub struct CasMirrorConfig {
    /// `grpc://host:port`, `grpcs://host:port`, `http(s)://...`, or bare `host:port`.
    pub endpoint: String,
    /// Primary REAPI instance name every blob is written to.
    pub instance_name: String,
    /// Extra instance names that also receive blobs of 256 KiB or more.
    pub mirror_instance_names: Vec<String>,
    /// Optional file holding a bearer token for CAS requests.
    pub token_path: Option<PathBuf>,
    /// Mirror newly persisted blobs asynchronously in the background.
    pub async_mirror: bool,
    /// Number of background uploader workers when `async_mirror` is enabled.
    pub uploaders: usize,
    /// Maximum total bytes buffered in the background mirror queue before dropping.
    pub max_queue_bytes: usize,
}

impl Default for CasMirrorConfig {
    fn default() -> Self {
        Self {
            endpoint: String::new(),
            instance_name: String::new(),
            mirror_instance_names: Vec::new(),
            token_path: None,
            async_mirror: true,
            uploaders: DEFAULT_UPLOADERS,
            max_queue_bytes: DEFAULT_MAX_QUEUE_BYTES,
        }
    }
}

/// Counts returned by [`CasMirror::mirror_commit`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct MirrorTreeStats {
    pub tree_id: String,
    pub total_blobs: i64,
    pub uploaded_blobs: i64,
    pub uploaded_bytes: i64,
}

/// Normalizes a configured CAS endpoint to an `http(s)://` URI (`grpc://` -> `http://`,
/// `grpcs://` -> `https://`, bare `host:port` -> `http://host:port`).
pub fn normalize_cas_endpoint(raw: &str) -> Result<String, String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err("CAS endpoint must not be empty".to_string());
    }
    let normalized = if let Some(rest) = trimmed.strip_prefix("grpc://") {
        format!("http://{rest}")
    } else if let Some(rest) = trimmed.strip_prefix("grpcs://") {
        format!("https://{rest}")
    } else if trimmed.starts_with("http://") || trimmed.starts_with("https://") {
        trimmed.to_string()
    } else if !trimmed.contains("://") {
        format!("http://{trimmed}")
    } else {
        return Err(format!("unsupported CAS endpoint scheme in {trimmed:?}"));
    };
    Endpoint::from_shared(normalized.clone())
        .map_err(|e| format!("invalid CAS endpoint {trimmed:?}: {e}"))?;
    Ok(normalized)
}

/// REAPI `ByteStream.Write` resource name:
/// `{instance}/uploads/{uuid}/blobs/{sha256}/{size}` (instance prefix omitted when empty).
pub fn bytestream_write_resource(instance_name: &str, sha256_hex: &str, size: usize) -> String {
    let upload = uuid::Uuid::new_v4();
    let inst = instance_name.trim_matches('/');
    if inst.is_empty() {
        format!("uploads/{upload}/blobs/{sha256_hex}/{size}")
    } else {
        format!("{inst}/uploads/{upload}/blobs/{sha256_hex}/{size}")
    }
}

struct TokenState {
    stamp: Option<(u64, SystemTime)>,
    header: Option<MetadataValue<Ascii>>,
}

/// Bearer token read from a file and re-read whenever its size or mtime changes.
struct BearerTokenSource {
    path: Option<PathBuf>,
    state: Mutex<TokenState>,
}

impl BearerTokenSource {
    fn new(path: Option<PathBuf>) -> Self {
        Self {
            path,
            state: Mutex::new(TokenState {
                stamp: None,
                header: None,
            }),
        }
    }

    fn header(&self) -> Option<MetadataValue<Ascii>> {
        let path = self.path.as_ref()?;
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let meta = match std::fs::metadata(path) {
            Ok(m) if m.is_file() && m.len() > 0 => m,
            _ => {
                state.stamp = None;
                state.header = None;
                return None;
            }
        };
        let stamp = (
            meta.len(),
            meta.modified().unwrap_or(SystemTime::UNIX_EPOCH),
        );
        if state.stamp != Some(stamp) {
            state.stamp = Some(stamp);
            state.header = std::fs::read_to_string(path).ok().and_then(|raw| {
                let token = raw.trim();
                (!token.is_empty())
                    .then(|| {
                        format!("Bearer {token}")
                            .parse::<MetadataValue<Ascii>>()
                            .ok()
                    })
                    .flatten()
            });
        }
        state.header.clone()
    }
}

#[derive(Clone)]
struct BlobRef {
    git_id: Vec<u8>,
    sha256: [u8; 32],
    size: usize,
}

struct ByteReservation {
    queued_bytes: Arc<AtomicUsize>,
    bytes: usize,
}

impl ByteReservation {
    fn try_acquire(
        queued_bytes: &Arc<AtomicUsize>,
        max_bytes: usize,
        bytes: usize,
    ) -> Option<Self> {
        let mut cur = queued_bytes.load(Ordering::Relaxed);
        loop {
            let next = match cur.checked_add(bytes) {
                Some(n) if n <= max_bytes => n,
                _ => return None,
            };
            match queued_bytes.compare_exchange_weak(cur, next, Ordering::AcqRel, Ordering::Relaxed)
            {
                Ok(_) => {
                    return Some(Self {
                        queued_bytes: Arc::clone(queued_bytes),
                        bytes,
                    });
                }
                Err(actual) => cur = actual,
            }
        }
    }
}

impl Drop for ByteReservation {
    fn drop(&mut self) {
        self.queued_bytes.fetch_sub(self.bytes, Ordering::Release);
    }
}

enum QueuedItem {
    Inline {
        sha256: [u8; 32],
        content: Bytes,
        _reservation: ByteReservation,
    },
    Stored {
        blobs: Arc<dyn BlobStore>,
        record: BlobRecord,
        _reservation: ByteReservation,
    },
}

struct QueueState {
    closed: bool,
    items: VecDeque<QueuedItem>,
}

struct CasMirrorInner {
    channels: Vec<Channel>,
    next_channel: AtomicUsize,
    primary_instance: String,
    extra_large_instances: Vec<String>,
    token: BearerTokenSource,
    endpoint: String,
    digest_cache: Mutex<lru::LruCache<Vec<u8>, ([u8; 32], usize)>>,
    async_mirror: bool,
    queued_bytes: Arc<AtomicUsize>,
    max_queue_bytes: usize,
    max_queue_items: usize,
    queue: Mutex<QueueState>,
    semaphore: Semaphore,
    dropped_total: Arc<AtomicU64>,
}

/// Client that mirrors commit trees and newly persisted blobs into a REAPI v2 CAS.
pub struct CasMirror {
    inner: Arc<CasMirrorInner>,
    workers: Vec<JoinHandle<()>>,
}

impl std::fmt::Debug for CasMirror {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CasMirror")
            .field("endpoint", &self.inner.endpoint)
            .field("primary_instance", &self.inner.primary_instance)
            .field("extra_large_instances", &self.inner.extra_large_instances)
            .field("async_mirror", &self.inner.async_mirror)
            .field("workers", &self.workers.len())
            .finish_non_exhaustive()
    }
}

impl Drop for CasMirror {
    fn drop(&mut self) {
        {
            let mut q = self.inner.queue.lock().unwrap_or_else(|e| e.into_inner());
            q.closed = true;
            q.items.clear();
        }
        self.inner.semaphore.close();
        for worker in &self.workers {
            worker.abort();
        }
    }
}

async fn retry_unavailable<T, F, Fut>(mut op: F) -> Result<T, tonic::Status>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<T, tonic::Status>>,
{
    let mut attempt = 0;
    loop {
        match op().await {
            Err(e) if attempt < 2 && e.code() == tonic::Code::Unavailable => {
                attempt += 1;
                tokio::time::sleep(Duration::from_millis(25 << attempt)).await;
            }
            res => return res,
        }
    }
}

fn cas_error(context: &str, status: tonic::Status) -> tonic::Status {
    tonic::Status::new(
        status.code(),
        format!("Bazel CAS {context} failed: {}", status.message()),
    )
}

impl CasMirrorInner {
    fn pick_channel(&self) -> Channel {
        let idx = self.next_channel.fetch_add(1, Ordering::Relaxed) % self.channels.len();
        self.channels[idx].clone()
    }

    fn request<T>(&self, body: T) -> tonic::Request<T> {
        let mut req = tonic::Request::new(body);
        if let Some(header) = self.token.header() {
            req.metadata_mut().insert("authorization", header);
        }
        req
    }

    fn cas_client(&self) -> ContentAddressableStorageClient<Channel> {
        ContentAddressableStorageClient::new(self.pick_channel())
            .max_decoding_message_size(CLIENT_MAX_MESSAGE_BYTES)
            .max_encoding_message_size(CLIENT_MAX_MESSAGE_BYTES)
    }

    fn bytestream_client(&self) -> ByteStreamClient<Channel> {
        ByteStreamClient::new(self.pick_channel())
            .max_decoding_message_size(CLIENT_MAX_MESSAGE_BYTES)
            .max_encoding_message_size(CLIENT_MAX_MESSAGE_BYTES)
    }

    async fn find_missing(
        &self,
        instance: &str,
        blobs: &[&BlobRef],
    ) -> Result<HashSet<[u8; 32]>, tonic::Status> {
        let mut missing = HashSet::new();
        for chunk in blobs.chunks(FIND_MISSING_CHUNK_SIZE) {
            let req = FindMissingBlobsRequest {
                instance_name: instance.to_string(),
                blob_digests: chunk
                    .iter()
                    .map(|b| Digest {
                        hash: hex::encode(b.sha256),
                        size_bytes: b.size as i64,
                    })
                    .collect(),
                digest_function: digest_function::Value::Sha256 as i32,
            };
            let resp = retry_unavailable(|| {
                let mut client = self.cas_client();
                let r = self.request(req.clone());
                async move { client.find_missing_blobs(r).await }
            })
            .await
            .map_err(|e| cas_error("FindMissingBlobs", e))?
            .into_inner();
            for d in resp.missing_blob_digests {
                let sha: [u8; 32] = hex::decode(d.hash.trim())
                    .ok()
                    .and_then(|b| b.try_into().ok())
                    .ok_or_else(|| {
                        tonic::Status::internal(format!(
                            "Bazel CAS returned invalid SHA-256 digest {:?}",
                            d.hash
                        ))
                    })?;
                missing.insert(sha);
            }
        }
        Ok(missing)
    }

    async fn batch_update(
        &self,
        instance: &str,
        items: &[([u8; 32], Bytes)],
    ) -> Result<(), tonic::Status> {
        let req = BatchUpdateBlobsRequest {
            instance_name: instance.to_string(),
            requests: items
                .iter()
                .map(|(sha, data)| batch_update_blobs_request::Request {
                    digest: Some(Digest {
                        hash: hex::encode(sha),
                        size_bytes: data.len() as i64,
                    }),
                    data: data.to_vec(),
                    compressor: compressor::Value::Identity as i32,
                })
                .collect(),
            digest_function: digest_function::Value::Sha256 as i32,
        };
        let single_near_limit = items.len() == 1 && req.encoded_len() > MAX_INLINE_BLOB_BYTES;
        let result = retry_unavailable(|| {
            let mut client = self.cas_client();
            let r = self.request(req.clone());
            async move { client.batch_update_blobs(r).await }
        })
        .await;
        let resp = match result {
            Ok(resp) => resp.into_inner(),
            // A lone blob just under 2 MiB can still exceed the cap once framed.
            Err(status)
                if single_near_limit
                    && matches!(
                        status.code(),
                        tonic::Code::ResourceExhausted | tonic::Code::InvalidArgument
                    ) =>
            {
                return self
                    .bytestream_write(instance, items[0].0, &items[0].1)
                    .await;
            }
            Err(status) => return Err(cas_error("BatchUpdateBlobs", status)),
        };
        if resp.responses.len() != items.len() {
            return Err(tonic::Status::internal(format!(
                "Bazel CAS BatchUpdateBlobs returned {} responses for {} blobs",
                resp.responses.len(),
                items.len()
            )));
        }
        for entry in resp.responses {
            if let Some(status) = entry.status.filter(|s| s.code != 0) {
                return Err(tonic::Status::new(
                    tonic::Code::from_i32(status.code),
                    format!(
                        "Bazel CAS BatchUpdateBlobs rejected {}: {}",
                        entry.digest.map(|d| d.hash).unwrap_or_default(),
                        status.message
                    ),
                ));
            }
        }
        Ok(())
    }

    async fn bytestream_write(
        &self,
        instance: &str,
        sha256: [u8; 32],
        content: &Bytes,
    ) -> Result<(), tonic::Status> {
        let total = content.len();
        let resource = bytestream_write_resource(instance, &hex::encode(sha256), total);
        let resp = retry_unavailable(|| {
            let mut chunks = Vec::with_capacity(total.div_ceil(BYTESTREAM_CHUNK_BYTES).max(1));
            let mut offset = 0usize;
            loop {
                let end = (offset + BYTESTREAM_CHUNK_BYTES).min(total);
                chunks.push(WriteRequest {
                    resource_name: resource.clone(),
                    write_offset: offset as i64,
                    finish_write: end == total,
                    data: content.slice(offset..end).to_vec(),
                });
                offset = end;
                if offset >= total {
                    break;
                }
            }
            let mut client = self.bytestream_client();
            let r = self.request(futures::stream::iter(chunks));
            async move { client.write(r).await }
        })
        .await
        .map_err(|e| cas_error("ByteStream.Write", e))?
        .into_inner();
        if resp.committed_size != total as i64 {
            return Err(tonic::Status::internal(format!(
                "Bazel CAS ByteStream.Write committed {} of {total} bytes",
                resp.committed_size
            )));
        }
        Ok(())
    }

    async fn upload_single_async(&self, sha256: [u8; 32], content: &Bytes) {
        if content.len() >= MAX_INLINE_BLOB_BYTES {
            if let Err(err) = self
                .bytestream_write(&self.primary_instance, sha256, content)
                .await
            {
                warn!(
                    instance = %self.primary_instance,
                    size_bytes = content.len(),
                    error = %err,
                    "background CAS ByteStream.Write upload failed"
                );
            }
            for inst in &self.extra_large_instances {
                if let Err(err) = self.bytestream_write(inst, sha256, content).await {
                    warn!(
                        instance = %inst,
                        size_bytes = content.len(),
                        error = %err,
                        "background CAS ByteStream.Write replication failed"
                    );
                }
            }
        } else {
            let item = [(sha256, content.clone())];
            if let Err(err) = self.batch_update(&self.primary_instance, &item).await {
                warn!(
                    instance = %self.primary_instance,
                    size_bytes = content.len(),
                    error = %err,
                    "background CAS BatchUpdateBlobs upload failed"
                );
            }
            if content.len() >= LARGE_BLOB_MULTI_INSTANCE_BYTES {
                for inst in &self.extra_large_instances {
                    if let Err(err) = self.batch_update(inst, &item).await {
                        warn!(
                            instance = %inst,
                            size_bytes = content.len(),
                            error = %err,
                            "background CAS BatchUpdateBlobs replication failed"
                        );
                    }
                }
            }
        }
    }
}

enum DequeuedWork {
    SmallBatch(Vec<([u8; 32], Bytes, ByteReservation)>),
    LargeInline {
        sha256: [u8; 32],
        content: Bytes,
        _reservation: ByteReservation,
    },
    Stored {
        blobs: Arc<dyn BlobStore>,
        record: BlobRecord,
        _reservation: ByteReservation,
    },
}

async fn uploader_worker_loop(inner: Arc<CasMirrorInner>) {
    loop {
        let permit = match inner.semaphore.acquire().await {
            Ok(p) => p,
            Err(_) => break,
        };
        permit.forget();

        let work = {
            let mut q = inner.queue.lock().unwrap_or_else(|e| e.into_inner());
            let Some(first) = q.items.pop_front() else {
                if q.closed {
                    break;
                }
                continue;
            };

            match first {
                QueuedItem::Stored {
                    blobs,
                    record,
                    _reservation,
                } => DequeuedWork::Stored {
                    blobs,
                    record,
                    _reservation,
                },
                QueuedItem::Inline {
                    sha256,
                    content,
                    _reservation,
                } if content.len() >= MAX_INLINE_BLOB_BYTES => DequeuedWork::LargeInline {
                    sha256,
                    content,
                    _reservation,
                },
                QueuedItem::Inline {
                    sha256,
                    content,
                    _reservation,
                } => {
                    let mut batch_wire_bytes = content.len() + PROTO_ENTRY_OVERHEAD_BYTES;
                    let mut batch = Vec::with_capacity(16);
                    batch.push((sha256, content, _reservation));

                    while batch.len() < MAX_BATCH_ITEMS {
                        let next_len = match q.items.front() {
                            Some(QueuedItem::Inline { content, .. })
                                if content.len() < MAX_INLINE_BLOB_BYTES =>
                            {
                                content.len()
                            }
                            _ => break,
                        };
                        let next_wire = next_len + PROTO_ENTRY_OVERHEAD_BYTES;
                        if batch_wire_bytes + next_wire > MAX_COALESCED_BATCH_WIRE_BYTES {
                            break;
                        }
                        let Ok(extra_permit) = inner.semaphore.try_acquire() else {
                            break;
                        };
                        extra_permit.forget();
                        let Some(QueuedItem::Inline {
                            sha256,
                            content,
                            _reservation,
                        }) = q.items.pop_front()
                        else {
                            break;
                        };
                        batch_wire_bytes += next_wire;
                        batch.push((sha256, content, _reservation));
                    }
                    DequeuedWork::SmallBatch(batch)
                }
            }
        };

        match work {
            DequeuedWork::SmallBatch(batch) => {
                let payload: Vec<([u8; 32], Bytes)> = batch
                    .iter()
                    .map(|(sha, content, _)| (*sha, content.clone()))
                    .collect();
                if let Err(err) = inner.batch_update(&inner.primary_instance, &payload).await {
                    warn!(
                        instance = %inner.primary_instance,
                        batch_len = batch.len(),
                        error = %err,
                        "background CAS BatchUpdateBlobs upload failed"
                    );
                }

                // Replicate blobs >= 256 KiB to every extra listed CAS instance.
                let large_items: Vec<([u8; 32], Bytes)> = batch
                    .iter()
                    .filter(|(_, content, _)| content.len() >= LARGE_BLOB_MULTI_INSTANCE_BYTES)
                    .map(|(sha, content, _)| (*sha, content.clone()))
                    .collect();
                if !large_items.is_empty() {
                    for inst in &inner.extra_large_instances {
                        if let Err(err) = inner.batch_update(inst, &large_items).await {
                            warn!(
                                instance = %inst,
                                batch_len = large_items.len(),
                                error = %err,
                                "background CAS BatchUpdateBlobs replication failed"
                            );
                        }
                    }
                }
                drop(batch);
            }
            DequeuedWork::LargeInline {
                sha256,
                content,
                _reservation,
            } => {
                inner.upload_single_async(sha256, &content).await;
                drop(_reservation);
            }
            DequeuedWork::Stored {
                blobs,
                record,
                _reservation,
            } => {
                match blobs.get_blob_range_with_record(&record, 0, None).await {
                    Ok(Some(content)) if !content.is_empty() => {
                        let sha256: [u8; 32] = Sha256::digest(&content).into();
                        inner
                            .digest_cache
                            .lock()
                            .unwrap_or_else(|e| e.into_inner())
                            .put(record.blob_id.clone(), (sha256, content.len()));
                        inner.upload_single_async(sha256, &content).await;
                    }
                    Ok(_) => {}
                    Err(err) => {
                        warn!(
                            blob_id = %hex::encode(&record.blob_id),
                            error = %err,
                            "background CAS mirror failed to read stored blob"
                        );
                    }
                }
                drop(_reservation);
            }
        }
    }
}

impl CasMirror {
    /// Builds a lazily connecting client and, when `config.async_mirror` is enabled inside a
    /// Tokio runtime, spawns background uploader workers.
    pub fn connect_lazy(config: &CasMirrorConfig) -> Result<Self, String> {
        let uri = normalize_cas_endpoint(&config.endpoint)?;
        let mut endpoint = Endpoint::from_shared(uri.clone())
            .map_err(|e| format!("invalid CAS endpoint {uri:?}: {e}"))?
            .connect_timeout(Duration::from_secs(5))
            .tcp_nodelay(true);
        if uri.starts_with("https://") {
            let _ = rustls::crypto::ring::default_provider().install_default();
            endpoint = endpoint
                .tls_config(ClientTlsConfig::new().with_native_roots())
                .map_err(|e| format!("CAS TLS config error: {e}"))?;
        }
        let worker_count = if config.async_mirror {
            config.uploaders.max(1)
        } else {
            0
        };
        let channel_count = worker_count.clamp(1, 8);
        let mut channels = Vec::with_capacity(channel_count);
        for _ in 0..channel_count {
            channels.push(endpoint.connect_lazy());
        }
        let primary_instance = config.instance_name.trim().to_string();
        let mut seen = HashSet::from([primary_instance.clone()]);
        let extra_large_instances = config
            .mirror_instance_names
            .iter()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty() && seen.insert(s.clone()))
            .collect();
        let inner = Arc::new(CasMirrorInner {
            channels,
            next_channel: AtomicUsize::new(0),
            primary_instance,
            extra_large_instances,
            token: BearerTokenSource::new(config.token_path.clone()),
            endpoint: uri,
            digest_cache: Mutex::new(lru::LruCache::new(
                NonZeroUsize::new(DIGEST_CACHE_ENTRIES).expect("non-zero cache size"),
            )),
            async_mirror: config.async_mirror,
            queued_bytes: Arc::new(AtomicUsize::new(0)),
            max_queue_bytes: config.max_queue_bytes,
            max_queue_items: MAX_QUEUE_ITEMS,
            queue: Mutex::new(QueueState {
                closed: false,
                items: VecDeque::new(),
            }),
            semaphore: Semaphore::new(0),
            dropped_total: Arc::new(AtomicU64::new(0)),
        });

        let mut workers = Vec::with_capacity(worker_count);
        if worker_count > 0 {
            if let Ok(handle) = Handle::try_current() {
                for _ in 0..worker_count {
                    let worker_inner = Arc::clone(&inner);
                    workers.push(handle.spawn(async move {
                        uploader_worker_loop(worker_inner).await;
                    }));
                }
            } else {
                warn!(
                    "CasMirror::connect_lazy called without Tokio runtime; async workers not started"
                );
            }
        }

        Ok(Self { inner, workers })
    }

    /// Returns whether background mirroring on blob writes is enabled.
    pub fn is_async_mirror_enabled(&self) -> bool {
        self.inner.async_mirror
    }

    /// Returns the shared counter of blobs dropped due to queue backpressure.
    pub fn dropped_counter(&self) -> Arc<AtomicU64> {
        Arc::clone(&self.inner.dropped_total)
    }

    /// Total blobs dropped due to bounded-queue backpressure.
    pub fn dropped_total(&self) -> u64 {
        self.inner.dropped_total.load(Ordering::Relaxed)
    }

    /// Current bytes reserved in the background mirror queue.
    pub fn queued_bytes(&self) -> usize {
        self.inner.queued_bytes.load(Ordering::Acquire)
    }

    /// Non-blockingly enqueues a newly persisted file blob for background CAS upload.
    /// Drops and increments [`Self::dropped_total`] when the bounded queue is full.
    pub fn enqueue_blob(&self, git_id: &[u8], content: Bytes) {
        if !self.inner.async_mirror || content.is_empty() {
            return;
        }
        let Some(reservation) = ByteReservation::try_acquire(
            &self.inner.queued_bytes,
            self.inner.max_queue_bytes,
            content.len(),
        ) else {
            self.inner.dropped_total.fetch_add(1, Ordering::Relaxed);
            return;
        };

        let sha256: [u8; 32] = Sha256::digest(&content).into();
        if !git_id.is_empty() {
            self.inner
                .digest_cache
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .put(git_id.to_vec(), (sha256, content.len()));
        }

        let mut q = self.inner.queue.lock().unwrap_or_else(|e| e.into_inner());
        if q.closed || q.items.len() >= self.inner.max_queue_items {
            drop(q);
            drop(reservation);
            self.inner.dropped_total.fetch_add(1, Ordering::Relaxed);
            return;
        }
        q.items.push_back(QueuedItem::Inline {
            sha256,
            content,
            _reservation: reservation,
        });
        self.inner.semaphore.add_permits(1);
    }

    /// Non-blockingly enqueues a blob that was streamed directly to `blobs` without buffering in
    /// memory on the RPC path. Workers read it from `blobs` when uploading.
    pub fn enqueue_stored_blob(&self, blobs: Arc<dyn BlobStore>, record: BlobRecord) {
        if !self.inner.async_mirror || record.content_size == 0 {
            return;
        }
        let Ok(size) = usize::try_from(record.content_size) else {
            self.inner.dropped_total.fetch_add(1, Ordering::Relaxed);
            return;
        };
        let Some(reservation) = ByteReservation::try_acquire(
            &self.inner.queued_bytes,
            self.inner.max_queue_bytes,
            size,
        ) else {
            self.inner.dropped_total.fetch_add(1, Ordering::Relaxed);
            return;
        };

        let mut q = self.inner.queue.lock().unwrap_or_else(|e| e.into_inner());
        if q.closed || q.items.len() >= self.inner.max_queue_items {
            drop(q);
            drop(reservation);
            self.inner.dropped_total.fetch_add(1, Ordering::Relaxed);
            return;
        }
        q.items.push_back(QueuedItem::Stored {
            blobs,
            record,
            _reservation: reservation,
        });
        self.inner.semaphore.add_permits(1);
    }

    /// Uploads every file blob reachable from `commit_id`'s root tree(s) (all terms of a
    /// conflicted commit) that the CAS is missing.
    pub async fn mirror_commit(
        &self,
        store: &CompositeStore,
        project_id: &str,
        commit_id: &[u8],
    ) -> Result<MirrorTreeStats, tonic::Status> {
        let (tree_id, blobs) = self
            .collect_commit_blobs(store, project_id, commit_id)
            .await?;
        let mut stats = MirrorTreeStats {
            tree_id,
            total_blobs: blobs.len() as i64,
            ..Default::default()
        };
        let mut uploaded: HashSet<[u8; 32]> = HashSet::new();
        let all: Vec<&BlobRef> = blobs.iter().collect();
        self.mirror_blobs_for_instance(
            store,
            project_id,
            &self.inner.primary_instance,
            &all,
            &mut uploaded,
            &mut stats,
        )
        .await?;
        let large: Vec<&BlobRef> = blobs
            .iter()
            .filter(|b| b.size >= LARGE_BLOB_MULTI_INSTANCE_BYTES)
            .collect();
        for inst in &self.inner.extra_large_instances {
            self.mirror_blobs_for_instance(
                store,
                project_id,
                inst,
                &large,
                &mut uploaded,
                &mut stats,
            )
            .await?;
        }
        stats.uploaded_blobs = uploaded.len() as i64;
        Ok(stats)
    }

    async fn collect_commit_blobs(
        &self,
        store: &CompositeStore,
        project_id: &str,
        commit_id: &[u8],
    ) -> Result<(String, Vec<BlobRef>), tonic::Status> {
        if commit_id == cc_common::ROOT_COMMIT_ID_BYTES {
            return Ok((cc_common::EMPTY_TREE_ID_HEX.to_string(), Vec::new()));
        }
        let commit = store.get_commit(project_id, commit_id).await?;
        let tree_id = commit
            .root_tree_id
            .first()
            .map(hex::encode)
            .unwrap_or_else(|| cc_common::EMPTY_TREE_ID_HEX.to_string());

        let mut visited_trees: HashSet<Vec<u8>> = HashSet::new();
        let mut file_ids: Vec<Vec<u8>> = Vec::new();
        let mut seen_files: HashSet<Vec<u8>> = HashSet::new();
        let mut queue: VecDeque<Vec<u8>> = commit.root_tree_id.into_iter().collect();
        while let Some(tid) = queue.pop_front() {
            if tid.is_empty()
                || tid == cc_common::EMPTY_TREE_ID_BYTES
                || !visited_trees.insert(tid.clone())
            {
                continue;
            }
            for entry in store.get_tree(project_id, &tid).await? {
                match entry.value.and_then(|v| v.value) {
                    Some(tree_value::Value::TreeId(sub)) => queue.push_back(sub),
                    Some(tree_value::Value::File(file)) if seen_files.insert(file.id.clone()) => {
                        file_ids.push(file.id);
                    }
                    _ => {}
                }
            }
        }

        // Hash blobs the cache has not seen, a bounded number at a time.
        let mut digests: HashMap<Vec<u8>, ([u8; 32], usize)> = HashMap::new();
        let mut to_hash = Vec::new();
        {
            let mut cache = self
                .inner
                .digest_cache
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            for id in &file_ids {
                match cache.get(id) {
                    Some(d) => {
                        digests.insert(id.clone(), *d);
                    }
                    None => to_hash.push(id.clone()),
                }
            }
        }
        let mut hashed = futures::stream::iter(to_hash.into_iter().map(|id| async move {
            let content = store.get_file_range(project_id, &id, 0, None).await?;
            let sha: [u8; 32] = Sha256::digest(&content).into();
            Ok::<_, tonic::Status>((id, (sha, content.len())))
        }))
        .buffer_unordered(HASH_CONCURRENCY);
        while let Some(res) = hashed.next().await {
            let (id, d) = res?;
            self.inner
                .digest_cache
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .put(id.clone(), d);
            digests.insert(id, d);
        }

        let mut by_sha: HashSet<[u8; 32]> = HashSet::new();
        let mut blobs = Vec::new();
        for id in file_ids {
            let (sha256, size) = digests[&id];
            // REAPI v2 treats the empty blob as always present.
            if size == 0 || !by_sha.insert(sha256) {
                continue;
            }
            blobs.push(BlobRef {
                git_id: id,
                sha256,
                size,
            });
        }
        Ok((tree_id, blobs))
    }

    async fn mirror_blobs_for_instance(
        &self,
        store: &CompositeStore,
        project_id: &str,
        instance: &str,
        blobs: &[&BlobRef],
        uploaded: &mut HashSet<[u8; 32]>,
        stats: &mut MirrorTreeStats,
    ) -> Result<(), tonic::Status> {
        if blobs.is_empty() {
            return Ok(());
        }
        let missing = self.inner.find_missing(instance, blobs).await?;
        let mut batch: Vec<([u8; 32], Bytes)> = Vec::new();
        let mut batch_wire = 0usize;
        for blob in blobs.iter().filter(|b| missing.contains(&b.sha256)) {
            let content = store
                .get_file_range(project_id, &blob.git_id, 0, None)
                .await?;
            if uploaded.insert(blob.sha256) {
                stats.uploaded_bytes += content.len() as i64;
            }
            if content.len() >= MAX_INLINE_BLOB_BYTES {
                self.inner
                    .bytestream_write(instance, blob.sha256, &content)
                    .await?;
                continue;
            }
            let wire = content.len() + PROTO_ENTRY_OVERHEAD_BYTES;
            if !batch.is_empty()
                && (batch.len() >= MAX_BATCH_ITEMS
                    || batch_wire + wire > MAX_COALESCED_BATCH_WIRE_BYTES)
            {
                self.inner.batch_update(instance, &batch).await?;
                batch.clear();
                batch_wire = 0;
            }
            batch_wire += wire;
            batch.push((blob.sha256, content));
        }
        if !batch.is_empty() {
            self.inner.batch_update(instance, &batch).await?;
        }
        Ok(())
    }
}
