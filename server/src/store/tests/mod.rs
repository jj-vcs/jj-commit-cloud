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

mod objects;
mod ops;
mod ranges;
mod repos;

use std::sync::Arc;

use super::{
    LocalFsBlobStore, MemoryBlobStore, MemoryMetadataStore, MetadataStore, ReplicatedBlobStore,
    ReplicatedBlobStoreConfig, SqliteMetadataStore,
};

pub(crate) use objects::{
    run_blob_store_contract_tests, run_first_writer_wins_contract_tests,
    run_object_metadata_contract_tests,
};
pub(crate) use ops::run_op_and_workspace_metadata_contract_tests;
pub(crate) use repos::run_repo_metadata_contract_tests;

/// Runs the full parameterized `MetadataStore` contract suite (projects/repos, objects,
/// first-writer-wins immutability, operations/op-heads, and workspaces) against any backend
/// implementation.
pub(crate) async fn run_metadata_store_contract_tests(meta: Arc<dyn MetadataStore>) {
    run_repo_metadata_contract_tests(meta.as_ref()).await;
    run_object_metadata_contract_tests(meta.as_ref()).await;
    run_op_and_workspace_metadata_contract_tests(meta.as_ref()).await;
    run_first_writer_wins_contract_tests(meta.as_ref()).await;
}

#[tokio::test]
async fn test_memory_metadata_store_contract_suite() {
    run_metadata_store_contract_tests(Arc::new(MemoryMetadataStore::new())).await;
}

#[tokio::test]
async fn test_sqlite_in_memory_metadata_store_contract_suite() {
    run_metadata_store_contract_tests(Arc::new(SqliteMetadataStore::in_memory().unwrap())).await;
}

#[tokio::test]
async fn test_sqlite_file_metadata_store_contract_suite() {
    let dir = tempfile::tempdir().unwrap();
    let meta = Arc::new(SqliteMetadataStore::open(&dir.path().join("contract.db")).unwrap());
    run_metadata_store_contract_tests(meta).await;
}

#[tokio::test]
async fn test_memory_blob_store_contract_suite() {
    run_blob_store_contract_tests(Arc::new(MemoryBlobStore::new())).await;
}

#[tokio::test]
async fn test_local_fs_blob_store_contract_suite() {
    let dir = tempfile::tempdir().unwrap();
    let blobs = Arc::new(LocalFsBlobStore::open(dir.path().join("blobs")).unwrap());
    run_blob_store_contract_tests(blobs).await;
}

#[tokio::test]
async fn test_replicated_blob_store_contract_suite() {
    // Exercise both default uncached mode (cache_capacity_bytes == 0) with a LocalFs primary +
    // in-memory peer and opt-in cached mode with an in-memory primary + LocalFs peer.
    let dir = tempfile::tempdir().unwrap();
    let local_fs = Arc::new(
        LocalFsBlobStore::open_with_location_id(dir.path().join("local"), "file://local").unwrap(),
    );
    let peer_mem = Arc::new(MemoryBlobStore::with_location("memory://peer"));
    let meta = Arc::new(MemoryMetadataStore::new());
    let repl_default = Arc::new(ReplicatedBlobStore::new(
        local_fs,
        vec![peer_mem],
        meta.clone(),
        ReplicatedBlobStoreConfig::default(),
    ));
    run_blob_store_contract_tests(repl_default).await;

    let local_mem = Arc::new(MemoryBlobStore::with_location("memory://local"));
    let peer_fs = Arc::new(
        LocalFsBlobStore::open_with_location_id(dir.path().join("peer"), "file://peer").unwrap(),
    );
    let repl_cached = Arc::new(ReplicatedBlobStore::new(
        local_mem,
        vec![peer_fs],
        meta,
        ReplicatedBlobStoreConfig {
            cache_capacity_bytes: 64 * 1024,
            ..ReplicatedBlobStoreConfig::default()
        },
    ));
    run_blob_store_contract_tests(repl_cached).await;
}
