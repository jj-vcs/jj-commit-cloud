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
//! every backend in that suite gets it. Each case goes through `get_blob_range`,
//! `get_blob_range_with_record` and `get_blob_range_stream`, on an empty blob, a small
//! one and one that spans more than one stream frame:
//!
//! - `offset == len` returns empty bytes;
//! - `offset > len` fails with `OutOfRange`;
//! - `length == None` and `length == Some(0)` both read to the end;
//! - a range running past the end returns the shorter remainder, also when
//!   `offset + length` overflows `u64`;
//! - a stream sends frames of 1 to 64 KiB, so an empty range sends none and the largest
//!   blob takes more than one, and a read that fails with `OutOfRange` sends no data first;
//! - a missing blob returns `None` for every range that would succeed on a present one,
//!   which `CompositeStore` reports as data loss. Past the end it may return `None` or
//!   `OutOfRange`: `CompositeStore` rejects those offsets before it calls the store.

use std::ops::Range;
use std::sync::Arc;

use bytes::Bytes;
use jj_server_common::{FILE_ID_LENGTH, FILE_STREAM_CHUNK_SIZE};

use super::super::{BlobRecord, BlobStore, StoreError, StoreResult};

/// Blob sizes to check: empty, smaller than a frame, and a bit over one frame.
const BLOB_LENS: [usize; 3] = [0, 10_000, FILE_STREAM_CHUNK_SIZE + 1_000];

const MISSING_ID: [u8; FILE_ID_LENGTH] = [0xcd; FILE_ID_LENGTH];

/// The three ways to read a range of a blob.
#[derive(Clone, Copy, Debug)]
enum Read {
    Range,
    RangeWithRecord,
    Stream,
}

const READS: [Read; 3] = [Read::Range, Read::RangeWithRecord, Read::Stream];

fn content(len: usize) -> Vec<u8> {
    (0..len).map(|i| (i % 251) as u8).collect()
}

/// A record for `blob_id` that names `blobs` as its location, as the shared suite's records
/// do, so location-aware backends take their production path.
fn record(blobs: &dyn BlobStore, blob_id: &[u8], len: usize) -> BlobRecord {
    BlobRecord {
        blob_id: blob_id.to_vec(),
        content_size: len as u64,
        inline_content: None,
        primary_location: Some(blobs.location_id().to_string()),
        replicated_locations: vec![blobs.location_id().to_string()],
    }
}

/// Reads `offset` and `length` of `record`'s blob through `read`, collecting a stream
/// into one buffer.
async fn read_range(
    blobs: &Arc<dyn BlobStore>,
    read: Read,
    record: &BlobRecord,
    offset: u64,
    length: Option<u64>,
) -> StoreResult<Option<Vec<u8>>> {
    let bytes = match read {
        Read::Range => {
            blobs
                .get_blob_range(&record.blob_id, offset, length)
                .await?
        }
        Read::RangeWithRecord => {
            blobs
                .get_blob_range_with_record(record, offset, length)
                .await?
        }
        Read::Stream => {
            let Some(mut rx) = blobs
                .clone()
                .get_blob_range_stream(record.clone(), offset, length)
                .await?
            else {
                return Ok(None);
            };
            let mut streamed = Vec::new();
            while let Some(frame) = rx.recv().await {
                // A read that fails with `OutOfRange` must send no data first, or a
                // past-the-end read could send bytes and still pass. Other errors, such as
                // `Corruption` on truncation, may come after data.
                let frame = frame.inspect_err(|err| {
                    assert!(
                        !matches!(err, StoreError::OutOfRange(_)) || streamed.is_empty(),
                        "stream of {} bytes sent {} bytes before {err:?} at offset {offset} \
                         length {length:?}",
                        record.content_size,
                        streamed.len()
                    );
                })?;
                assert!(
                    (1..=FILE_STREAM_CHUNK_SIZE).contains(&frame.len()),
                    "stream sent a {}-byte frame at offset {offset} length {length:?}",
                    frame.len()
                );
                streamed.extend_from_slice(&frame);
            }
            return Ok(Some(streamed));
        }
    };
    Ok(bytes.map(|bytes| bytes.to_vec()))
}

/// A range read that succeeds, and the slice of the blob it returns.
struct OkCase {
    offset: u64,
    length: Option<u64>,
    expected: Range<usize>,
}

fn ok_cases(len: usize) -> Vec<OkCase> {
    let case = |offset: usize, length, expected| OkCase {
        offset: offset as u64,
        length,
        expected,
    };
    // For an empty blob every case collapses to `offset == len == 0`.
    let mid = len / 3;
    let last = len.saturating_sub(1);
    let near_end = len.saturating_sub(10);
    // On the largest blob this read takes more than one frame from a non-zero start.
    let inner = len.min(500);
    vec![
        case(0, None, 0..len),
        case(inner, None, inner..len),
        case(0, Some(0), 0..len),
        case(0, Some(1), 0..len.min(1)),
        case(mid, Some(mid as u64), mid..2 * mid),
        case(mid, Some(0), mid..len),
        case(last, None, last..len),
        case(near_end, Some(5_000), near_end..len),
        case(mid, Some(u64::MAX), mid..len),
        case(len, None, len..len),
        case(len, Some(10), len..len),
    ]
}

/// Checks the range-read contract on `blobs`, which must not already hold any of the
/// blob ids this uses with different content.
pub(crate) async fn run_blob_range_contract_tests(blobs: Arc<dyn BlobStore>) {
    for (i, len) in BLOB_LENS.into_iter().enumerate() {
        let blob_id = [0xa0 + i as u8; FILE_ID_LENGTH];
        check_blob(&blobs, &blob_id, len).await;
    }
}

async fn check_blob(blobs: &Arc<dyn BlobStore>, blob_id: &[u8], len: usize) {
    let data = content(len);
    blobs
        .put_blob(blob_id, Bytes::from(data.clone()))
        .await
        .unwrap_or_else(|err| panic!("put_blob of {len} bytes: {err:?}"));
    let present = record(blobs.as_ref(), blob_id, len);
    let missing = record(blobs.as_ref(), &MISSING_ID, len);

    for read in READS {
        for OkCase {
            offset,
            length,
            expected,
        } in ok_cases(len)
        {
            let at = format!("{read:?} of {len} bytes at offset {offset} length {length:?}");
            let got = read_range(blobs, read, &present, offset, length)
                .await
                .unwrap_or_else(|err| panic!("{at}: {err:?}"))
                .unwrap_or_else(|| panic!("{at}: blob was just written"));
            assert_eq!(got[..], data[expected], "{at}");
        }

        let length = None;
        for offset in [len as u64 + 1, u64::MAX] {
            let at = format!("{read:?} of {len} bytes at offset {offset} length {length:?}");
            let result = read_range(blobs, read, &present, offset, length).await;
            assert!(
                matches!(result, Err(StoreError::OutOfRange(_))),
                "{at}: {result:?}"
            );
        }

        for OkCase { offset, length, .. } in ok_cases(len) {
            let at = format!(
                "{read:?} of a missing {len}-byte blob at offset {offset} length {length:?}"
            );
            let result = read_range(blobs, read, &missing, offset, length).await;
            assert!(matches!(result, Ok(None)), "{at}: {result:?}");
        }
        for offset in [len as u64 + 1, u64::MAX] {
            let at = format!(
                "{read:?} of a missing {len}-byte blob at offset {offset} length {length:?}"
            );
            let result = read_range(blobs, read, &missing, offset, length).await;
            assert!(
                matches!(result, Ok(None) | Err(StoreError::OutOfRange(_))),
                "{at}: {result:?}"
            );
        }
    }
}
