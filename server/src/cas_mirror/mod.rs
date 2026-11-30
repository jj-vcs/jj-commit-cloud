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

//! Mirrors a commit's file blobs into a Bazel Remote Execution API v2 CAS (for example
//! Buildbarn) so remote builds of that commit find every input already uploaded.
//!
//! # Authority and Crash-Safety Ordering
//! jj-cc-server stays authoritative; the CAS is a cache. Blobs are content addressed by
//! SHA-256, so a mirror interrupted halfway leaves only valid blobs behind and a retry uploads
//! the remainder. Only file blobs are pushed (no REAPI `Directory` messages), matching the
//! Cloud jj demo server: build clients construct their own input roots.
//!
//! # Concurrency and Merge Invariants
//! A bounded process-wide LRU caches `git blob id -> (sha256, size)`, so repeat mirrors of
//! related commits read only blobs they have not hashed before. Uploads go through
//! `FindMissingBlobs` (1,000 digests per call) first, then `BatchUpdateBlobs` batches coalesced
//! under Buildbarn's 2 MiB message cap, and `ByteStream.Write` for blobs of 2 MiB or more.
//!
//! # Cross-Process and RPC Boundaries
//! Every CAS request carries `Authorization: Bearer <token>` when the optional token file
//! exists and is non-empty (re-read when it changes, for projected ServiceAccount tokens).
//! `UNAVAILABLE` responses retry up to three times. Blobs of 256 KiB or more are also written to
//! each extra mirror instance name, because Buildbarn scopes large chunked blobs per instance.

#[cfg(test)]
mod tests;

use std::collections::{HashMap, HashSet, VecDeque};
use std::num::NonZeroUsize;
use std::path::PathBuf;
use std::sync::Mutex;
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
use tonic::metadata::{Ascii, MetadataValue};
use tonic::transport::{Channel, ClientTlsConfig, Endpoint};

use crate::store::CompositeStore;

/// Buildbarn's default gRPC message cap; blobs at or above it use `ByteStream.Write`.
pub const MAX_INLINE_BLOB_BYTES: usize = 2 * 1024 * 1024;
/// Blobs at or above this size are also written to every extra mirror instance.
pub const LARGE_BLOB_MULTI_INSTANCE_BYTES: usize = 256 * 1024;
/// Chunk size for `ByteStream.Write`.
pub const BYTESTREAM_CHUNK_BYTES: usize = 512 * 1024;
/// Digests per `FindMissingBlobs` call.
pub const FIND_MISSING_CHUNK_SIZE: usize = 1_000;
// Headroom under the 2 MiB cap for request framing.
const MAX_COALESCED_BATCH_WIRE_BYTES: usize = MAX_INLINE_BLOB_BYTES - 16 * 1024;
const MAX_BATCH_ITEMS: usize = 64;
const PROTO_ENTRY_OVERHEAD_BYTES: usize = 128;
const CLIENT_MAX_MESSAGE_BYTES: usize = 16 * 1024 * 1024;
const DIGEST_CACHE_ENTRIES: usize = 262_144;
const HASH_CONCURRENCY: usize = 16;

/// CAS mirror settings (`--bazel-cas-*` flags).
#[derive(Clone, Debug, Default)]
pub struct CasMirrorConfig {
    /// `grpc://host:port`, `grpcs://host:port`, `http(s)://...`, or bare `host:port`.
    pub endpoint: String,
    /// Primary REAPI instance name every blob is written to.
    pub instance_name: String,
    /// Extra instance names that also receive blobs of 256 KiB or more.
    pub mirror_instance_names: Vec<String>,
    /// Optional file holding a bearer token for CAS requests.
    pub token_path: Option<PathBuf>,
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

/// Client that mirrors commit trees into a REAPI v2 CAS.
pub struct CasMirror {
    channel: Channel,
    primary_instance: String,
    extra_large_instances: Vec<String>,
    token: BearerTokenSource,
    endpoint: String,
    digest_cache: Mutex<lru::LruCache<Vec<u8>, ([u8; 32], usize)>>,
}

impl std::fmt::Debug for CasMirror {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CasMirror")
            .field("endpoint", &self.endpoint)
            .field("primary_instance", &self.primary_instance)
            .field("extra_large_instances", &self.extra_large_instances)
            .finish_non_exhaustive()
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

impl CasMirror {
    /// Builds a lazily connecting client; the first RPC opens the connection.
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
        let primary_instance = config.instance_name.trim().to_string();
        let mut seen = HashSet::from([primary_instance.clone()]);
        let extra_large_instances = config
            .mirror_instance_names
            .iter()
            .map(|s| s.trim().to_string())
            .filter(|s| seen.insert(s.clone()))
            .collect();
        Ok(Self {
            channel: endpoint.connect_lazy(),
            primary_instance,
            extra_large_instances,
            token: BearerTokenSource::new(config.token_path.clone()),
            endpoint: uri,
            digest_cache: Mutex::new(lru::LruCache::new(
                NonZeroUsize::new(DIGEST_CACHE_ENTRIES).expect("non-zero cache size"),
            )),
        })
    }

    fn request<T>(&self, body: T) -> tonic::Request<T> {
        let mut req = tonic::Request::new(body);
        if let Some(header) = self.token.header() {
            req.metadata_mut().insert("authorization", header);
        }
        req
    }

    fn cas_client(&self) -> ContentAddressableStorageClient<Channel> {
        ContentAddressableStorageClient::new(self.channel.clone())
            .max_decoding_message_size(CLIENT_MAX_MESSAGE_BYTES)
            .max_encoding_message_size(CLIENT_MAX_MESSAGE_BYTES)
    }

    fn bytestream_client(&self) -> ByteStreamClient<Channel> {
        ByteStreamClient::new(self.channel.clone())
            .max_decoding_message_size(CLIENT_MAX_MESSAGE_BYTES)
            .max_encoding_message_size(CLIENT_MAX_MESSAGE_BYTES)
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
            &self.primary_instance,
            &all,
            &mut uploaded,
            &mut stats,
        )
        .await?;
        let large: Vec<&BlobRef> = blobs
            .iter()
            .filter(|b| b.size >= LARGE_BLOB_MULTI_INSTANCE_BYTES)
            .collect();
        for inst in &self.extra_large_instances {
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
            let mut cache = self.digest_cache.lock().unwrap_or_else(|e| e.into_inner());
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
            self.digest_cache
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
        let missing = self.find_missing(instance, blobs).await?;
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
                self.bytestream_write(instance, blob.sha256, &content)
                    .await?;
                continue;
            }
            let wire = content.len() + PROTO_ENTRY_OVERHEAD_BYTES;
            if !batch.is_empty()
                && (batch.len() >= MAX_BATCH_ITEMS
                    || batch_wire + wire > MAX_COALESCED_BATCH_WIRE_BYTES)
            {
                self.batch_update(instance, &batch).await?;
                batch.clear();
                batch_wire = 0;
            }
            batch_wire += wire;
            batch.push((blob.sha256, content));
        }
        if !batch.is_empty() {
            self.batch_update(instance, &batch).await?;
        }
        Ok(())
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
}
