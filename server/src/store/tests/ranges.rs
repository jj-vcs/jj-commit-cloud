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

//! Range-read contract for any `BlobStore`, run by `run_blob_store_contract_tests`, so
//! every backend in that suite gets it:
//!
//! - `offset == len` returns empty bytes;
//! - `offset > len` fails with `OutOfRange`;
//! - `length == None` and `length == Some(0)` both read to the end;
//! - a range running past the end returns the shorter remainder, also when
//!   `offset + length` overflows `u64`;
//! - a missing blob returns `None`. `get_blob_range` has no size to check, so it returns
//!   `None` at any offset. `get_blob_range_stream` checks the offset against the
//!   record's size first, so it returns `None` up to `offset == content_size` and
//!   `OutOfRange` past it.

use std::ops::Range;
use std::sync::Arc;

use bytes::Bytes;

use super::super::{BlobLimits, BlobRecord, BlobStore, MemoryBlobStore, StoreError};

const LEN: usize = 10_000;
const BLOB_ID: [u8; 20] = [0xab; 20];
const MISSING_ID: [u8; 20] = [0xcd; 20];

fn content() -> Vec<u8> {
    (0..LEN as u32).map(|i| (i % 251) as u8).collect()
}

/// A record for `blob_id` that names `blobs` as its location, as the shared suite's records
/// do, so location-aware backends take their production path.
fn record(blobs: &dyn BlobStore, blob_id: &[u8]) -> BlobRecord {
    BlobRecord {
        blob_id: blob_id.to_vec(),
        content_size: LEN as u64,
        inline_content: None,
        primary_location: Some(blobs.location_id().to_string()),
        replicated_locations: vec![blobs.location_id().to_string()],
    }
}

/// A range read that succeeds, and the slice of `content()` it returns.
struct OkCase {
    offset: u64,
    length: Option<u64>,
    expected: Range<usize>,
}

fn ok_cases() -> Vec<OkCase> {
    let case = |offset, length, expected| OkCase {
        offset,
        length,
        expected,
    };
    vec![
        case(0, None, 0..LEN),
        case(0, Some(0), 0..LEN),
        case(0, Some(1), 0..1),
        case(1234, Some(4321), 1234..5555),
        case(1234, Some(0), 1234..LEN),
        case(LEN as u64 - 1, None, LEN - 1..LEN),
        case(9_000, Some(5_000), 9_000..LEN),
        case(5_000, Some(u64::MAX), 5_000..LEN),
        case(LEN as u64, None, LEN..LEN),
        case(LEN as u64, Some(10), LEN..LEN),
    ]
}

/// Offsets past the end, which both reads refuse with `OutOfRange`.
const OUT_OF_RANGE_OFFSETS: [u64; 2] = [LEN as u64 + 1, u64::MAX];

/// Checks the range-read contract on `blobs`, which must not already hold `BLOB_ID`
/// with different content.
pub(crate) async fn run_blob_range_contract_tests(blobs: Arc<dyn BlobStore>) {
    let data = content();
    blobs
        .put_blob(&BLOB_ID, Bytes::from(data.clone()))
        .await
        .unwrap();
    let present = record(blobs.as_ref(), &BLOB_ID);
    let missing = record(blobs.as_ref(), &MISSING_ID);

    for OkCase {
        offset,
        length,
        expected,
    } in ok_cases()
    {
        let got = blobs
            .get_blob_range(&BLOB_ID, offset, length)
            .await
            .unwrap()
            .expect("blob was just written");
        assert_eq!(
            got[..],
            data[expected.clone()],
            "offset {offset} length {length:?}"
        );

        let mut rx = blobs
            .clone()
            .get_blob_range_stream(present.clone(), offset, length)
            .await
            .unwrap()
            .expect("blob was just written");
        if expected.is_empty() {
            // An empty range sends no frames at all, not an empty one.
            assert!(
                rx.recv().await.is_none(),
                "stream offset {offset} length {length:?}: expected no frames"
            );
            continue;
        }
        let mut streamed = Vec::new();
        while let Some(chunk) = rx.recv().await {
            streamed.extend_from_slice(&chunk.unwrap());
        }
        assert_eq!(
            streamed[..],
            data[expected],
            "stream offset {offset} length {length:?}"
        );
    }

    for offset in OUT_OF_RANGE_OFFSETS {
        let err = blobs
            .get_blob_range(&BLOB_ID, offset, None)
            .await
            .unwrap_err();
        assert!(
            matches!(err, StoreError::OutOfRange(_)),
            "offset {offset}: {err:?}"
        );
        let err = blobs
            .clone()
            .get_blob_range_stream(present.clone(), offset, None)
            .await
            .unwrap_err();
        assert!(
            matches!(err, StoreError::OutOfRange(_)),
            "stream offset {offset}: {err:?}"
        );
        // The stream checks the offset against the record's size before looking for the
        // payload, so a missing blob past the end is also `OutOfRange`.
        let err = blobs
            .clone()
            .get_blob_range_stream(missing.clone(), offset, None)
            .await
            .unwrap_err();
        assert!(
            matches!(err, StoreError::OutOfRange(_)),
            "missing blob, stream offset {offset}: {err:?}"
        );
    }

    for offset in [0, LEN as u64, u64::MAX] {
        let got = blobs
            .get_blob_range(&MISSING_ID, offset, None)
            .await
            .unwrap();
        assert!(got.is_none(), "missing blob, offset {offset}");
    }
    for offset in [0, LEN as u64] {
        let got = blobs
            .clone()
            .get_blob_range_stream(missing.clone(), offset, None)
            .await
            .unwrap();
        assert!(got.is_none(), "missing blob stream, offset {offset}");
    }
}

/// The default streaming read with a small window takes many windows per range, which the
/// default-sized backends in the shared suite never exercise.
#[tokio::test]
async fn test_blob_range_contract_with_1_kib_stream_window() {
    let blobs = MemoryBlobStore::new()
        .with_limits(BlobLimits {
            stream_window_bytes: 1024,
        })
        .unwrap();
    run_blob_range_contract_tests(Arc::new(blobs)).await;
}
