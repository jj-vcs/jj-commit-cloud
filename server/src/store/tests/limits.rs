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

//! Tests that each configurable limit is honoured where it is used.

use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use tempfile::TempDir;

use super::super::{
    BlobLimits, BlobRecord, BlobStore, CompositeStore, DEFAULT_MAX_UPLOAD_BYTES,
    DEFAULT_STREAM_MEMORY_BUDGET_BYTES, LocalFsBlobStore, MemoryBlobStore, MemoryMetadataStore,
    MetadataLimits, StoreError, StoreResult, UploadBudget,
};

fn budget(bytes: usize) -> UploadBudget {
    UploadBudget::try_new(bytes).unwrap()
}

fn write_temp_file(dir: &TempDir, data: &[u8]) -> PathBuf {
    let path = dir.path().join("upload.tmp");
    std::fs::write(&path, data).unwrap();
    path
}

#[tokio::test]
async fn test_memory_fallback_upload_over_configured_budget_fails_without_hanging() {
    let store = MemoryBlobStore::new().with_upload_budget(budget(1024));
    let dir = tempfile::tempdir().unwrap();
    let path = write_temp_file(&dir, &[7u8; 2048]);

    let result = tokio::time::timeout(
        Duration::from_secs(5),
        store.put_blob_from_file(&[1u8; 20], &path, 2048),
    )
    .await
    .expect("an upload larger than the budget must fail, not wait for permits");
    assert!(
        matches!(result, Err(StoreError::ResourceExhausted(_))),
        "{result:?}"
    );

    // An upload within the budget still succeeds.
    let path = write_temp_file(&dir, &[7u8; 512]);
    store
        .put_blob_from_file(&[2u8; 20], &path, 512)
        .await
        .unwrap();
    assert_eq!(
        store.get_blob(&[2u8; 20]).await.unwrap().unwrap().len(),
        512
    );
}

#[test]
fn test_memory_stores_without_limits_share_the_global_budget() {
    // Checked by identity rather than by draining the real global budget, which
    // other tests running in parallel also use.
    let a = MemoryBlobStore::new();
    let b = MemoryBlobStore::with_location("memory://other");
    assert_eq!(a.limits(), BlobLimits::default());
    assert_eq!(
        a.upload_budget().bytes(),
        DEFAULT_STREAM_MEMORY_BUDGET_BYTES as u64
    );
    assert!(
        a.upload_budget().is_shared_with(&UploadBudget::global()),
        "new() must use the process-global budget"
    );
    assert!(
        a.upload_budget().is_shared_with(&b.upload_budget()),
        "stores without limits must share one budget"
    );

    let own = MemoryBlobStore::new().with_upload_budget(budget(1024));
    assert!(
        !own.upload_budget().is_shared_with(&UploadBudget::global()),
        "with_upload_budget must replace the global budget"
    );
    assert_eq!(own.upload_budget().bytes(), 1024);
}

/// Wraps a `MemoryBlobStore` and records every range read, so a test can see
/// the windows the default `get_blob_range_stream` asks for.
struct RecordingBlobStore {
    inner: MemoryBlobStore,
    reads: Mutex<Vec<(u64, Option<u64>)>>,
}

#[async_trait::async_trait]
impl BlobStore for RecordingBlobStore {
    fn location_id(&self) -> &str {
        self.inner.location_id()
    }

    fn limits(&self) -> BlobLimits {
        self.inner.limits()
    }

    fn upload_budget(&self) -> UploadBudget {
        self.inner.upload_budget()
    }

    async fn put_blob(&self, blob_id: &[u8], data: Bytes) -> StoreResult<()> {
        self.inner.put_blob(blob_id, data).await
    }

    async fn get_blob(&self, blob_id: &[u8]) -> StoreResult<Option<Bytes>> {
        self.inner.get_blob(blob_id).await
    }

    async fn get_blob_range(
        &self,
        blob_id: &[u8],
        offset: u64,
        length: Option<u64>,
    ) -> StoreResult<Option<Bytes>> {
        self.reads.lock().unwrap().push((offset, length));
        self.inner.get_blob_range(blob_id, offset, length).await
    }
}

#[tokio::test]
async fn test_default_stream_reads_in_configured_windows() {
    let store = Arc::new(RecordingBlobStore {
        inner: MemoryBlobStore::new()
            .with_limits(BlobLimits {
                stream_window_bytes: 1024,
            })
            .unwrap()
            .with_upload_budget(budget(64 * 1024)),
        reads: Mutex::new(Vec::new()),
    });
    assert!(
        store
            .upload_budget()
            .is_shared_with(&store.inner.upload_budget()),
        "the wrapper must forward upload_budget() to the store it wraps"
    );
    let data: Vec<u8> = (0..10_000u32).map(|i| (i % 251) as u8).collect();
    let blob_id = vec![4u8; 20];
    store
        .put_blob(&blob_id, Bytes::from(data.clone()))
        .await
        .unwrap();
    let record = BlobRecord {
        blob_id: blob_id.clone(),
        content_size: data.len() as u64,
        inline_content: None,
        primary_location: None,
        replicated_locations: Vec::new(),
    };

    // (offset, length, expected range requests). With a 1 KiB window, each request asks
    // for one window; a read to the end (`None`) adds one probe byte to its last window,
    // and an empty range at the end asks for a single byte.
    let to_end_of_10_000 = {
        let mut requests: Vec<(u64, Option<u64>)> =
            (0..9).map(|i| (i * 1024, Some(1024))).collect();
        requests.push((9 * 1024, Some(10_000 - 9 * 1024 + 1)));
        requests
    };
    let cases: Vec<(u64, Option<u64>, Vec<(u64, Option<u64>)>)> = vec![
        (0, None, to_end_of_10_000),
        (
            1500,
            Some(5000),
            vec![
                (1500, Some(1024)),
                (2524, Some(1024)),
                (3548, Some(1024)),
                (4572, Some(1024)),
                (5596, Some(904)),
            ],
        ),
        (9999, None, vec![(9999, Some(2))]),
        // `Some(0)` also reads to the end, so it probes too.
        (9999, Some(0), vec![(9999, Some(2))]),
        // A positive length ending exactly at the end does not probe.
        (9999, Some(1), vec![(9999, Some(1))]),
        (10_000, None, vec![(10_000, Some(1))]),
    ];

    for (offset, length, expected_requests) in cases {
        store.reads.lock().unwrap().clear();
        let mut rx = store
            .clone()
            .get_blob_range_stream(record.clone(), offset, length)
            .await
            .unwrap()
            .unwrap();
        let mut got = Vec::new();
        while let Some(chunk) = rx.recv().await {
            got.extend_from_slice(&chunk.unwrap());
        }
        let end = match length {
            None | Some(0) => data.len(),
            Some(n) => offset as usize + n as usize,
        };
        assert_eq!(got, data[offset as usize..end], "offset {offset}");

        let requests = store.reads.lock().unwrap().clone();
        assert_eq!(
            requests, expected_requests,
            "range requests for offset {offset} length {length:?}"
        );
    }
}

/// A store whose own `limits()` skips validation and reports a zero window. Every read
/// fails with `Backend`, so a test can tell whether the guard ran before any read.
struct ZeroWindowBlobStore;

#[async_trait::async_trait]
impl BlobStore for ZeroWindowBlobStore {
    fn location_id(&self) -> &str {
        "memory://zero-window"
    }

    fn limits(&self) -> BlobLimits {
        BlobLimits {
            stream_window_bytes: 0,
        }
    }

    async fn put_blob(&self, _blob_id: &[u8], _data: Bytes) -> StoreResult<()> {
        Ok(())
    }

    async fn get_blob(&self, _blob_id: &[u8]) -> StoreResult<Option<Bytes>> {
        Err(StoreError::Backend(
            "the zero-window guard must run before any read".to_string(),
        ))
    }
}

#[tokio::test]
async fn test_default_stream_refuses_a_zero_window_before_reading() {
    let store = Arc::new(ZeroWindowBlobStore);
    let blob_id = vec![5u8; 20];
    let record = BlobRecord {
        blob_id,
        content_size: 10,
        inline_content: None,
        primary_location: None,
        replicated_locations: Vec::new(),
    };
    let result = tokio::time::timeout(
        Duration::from_secs(5),
        store.get_blob_range_stream(record, 0, None),
    )
    .await
    .expect("a zero window must fail, not stall");
    assert!(
        matches!(result, Err(StoreError::InvalidArgument(_))),
        "{:?}",
        result.err()
    );
}

#[test]
fn test_invalid_limits_are_refused_by_the_builders() {
    assert!(
        MemoryBlobStore::new()
            .with_limits(BlobLimits {
                stream_window_bytes: 0,
            })
            .is_err(),
        "a zero stream window must be refused"
    );
    assert!(
        CompositeStore::in_memory()
            .with_metadata_limits(MetadataLimits {
                max_upload_bytes: 0
            })
            .is_err(),
        "a zero upload cap must be refused"
    );
}

#[test]
fn test_composite_store_shares_the_blob_store_budget() {
    let blobs = MemoryBlobStore::new().with_upload_budget(budget(4096));
    let blob_budget = blobs.upload_budget();
    let store = CompositeStore::new(Arc::new(MemoryMetadataStore::new()), Arc::new(blobs));
    assert!(
        store.upload_budget().is_shared_with(&blob_budget),
        "staging buffers and the blob store's uploads must draw from one budget"
    );

    // Memory takes the same budget again, but not a second one, since it buffers uploads.
    let store = store.with_upload_budget(blob_budget).unwrap();
    assert!(
        matches!(
            store.with_upload_budget(budget(4096)),
            Err(StoreError::InvalidArgument(_))
        ),
        "a second budget next to a buffering blob store must be refused"
    );

    // LocalFs uploads from disk and never uses the budget, so any budget is accepted.
    let dir = tempfile::tempdir().unwrap();
    let local = LocalFsBlobStore::open(dir.path()).unwrap();
    let store = CompositeStore::new(Arc::new(MemoryMetadataStore::new()), Arc::new(local))
        .with_upload_budget(budget(4096))
        .unwrap();
    assert_eq!(store.upload_budget().bytes(), 4096);
}

#[test]
fn test_max_upload_bytes_is_what_the_blob_store_can_store() {
    let meta = || Arc::new(MemoryMetadataStore::new());

    // A store that buffers uploads can take at most its budget.
    let memory = CompositeStore::new(
        meta(),
        Arc::new(MemoryBlobStore::new().with_upload_budget(budget(4096))),
    );
    assert_eq!(memory.max_upload_bytes(), 4096);
    let memory = memory
        .with_metadata_limits(MetadataLimits {
            max_upload_bytes: 1000,
        })
        .unwrap();
    assert_eq!(memory.max_upload_bytes(), 1000, "a lower cap still applies");

    // A store that uploads from disk takes up to the cap, whatever the budget.
    let dir = tempfile::tempdir().unwrap();
    let local = CompositeStore::new(
        meta(),
        Arc::new(LocalFsBlobStore::open(dir.path()).unwrap()),
    )
    .with_upload_budget(budget(4096))
    .unwrap();
    assert_eq!(local.max_upload_bytes(), DEFAULT_MAX_UPLOAD_BYTES);
}
