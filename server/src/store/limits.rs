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

//! Named, configurable storage limits.
//!
//! Each value replaces a constant that existed before, and its default is that
//! constant's value. There are three kinds:
//! - [`MetadataLimits`] are request limits that `CompositeStore` holds and
//!   `WriteFileStream` enforces, whatever the backend: the upload cap.
//!   `CompositeStore`'s own write methods do not check it. The tree page cap stays a
//!   constant, because the daemon slices cached trees at the same fixed value.
//! - [`BlobLimits`] are properties of one `BlobStore` that only its default
//!   methods use: the read window of the default streaming read.
//! - [`UploadBudget`] bounds upload data held in memory. One budget covers
//!   `WriteFileStream`'s staging buffers, `CompositeStore`'s inline reads of
//!   spilled files and the default `put_blob_from_file`.

use std::sync::{Arc, LazyLock};

use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use super::{StoreError, StoreResult};

/// Default cap on one streamed file upload (512 MiB).
pub const DEFAULT_MAX_UPLOAD_BYTES: u64 = 512 * 1024 * 1024;

/// Default read window (4 MiB) used by the default
/// [`super::BlobStore::get_blob_range_stream`] for backends without a native
/// streaming reader.
pub const DEFAULT_STREAM_WINDOW_BYTES: u64 = 4 * 1024 * 1024;

/// Default size (256 MiB) of the [`UploadBudget`].
pub const DEFAULT_STREAM_MEMORY_BUDGET_BYTES: usize = 256 * 1024 * 1024;

/// Limits of one [`super::BlobStore`], used only by its default methods.
///
/// A backend with its own streaming reader (such as LocalFs) does not use them.
/// A wrapping backend must forward [`super::BlobStore::limits`] to the store it
/// wraps, or it falls back to the defaults.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BlobLimits {
    /// Bytes requested per range read by the default streaming read. When the
    /// read runs to the end of the blob (`length` `None` or `Some(0)`), the
    /// last window asks for one extra byte to detect a payload longer than its
    /// record, and an empty range at the end reads one byte for the same
    /// reason. Chunks already sent sit in the stream's bounded channel, so a
    /// slow reader can hold more than one window, and no budget bounds the
    /// total across streams.
    pub stream_window_bytes: u64,
}

impl Default for BlobLimits {
    fn default() -> Self {
        Self {
            stream_window_bytes: DEFAULT_STREAM_WINDOW_BYTES,
        }
    }
}

impl BlobLimits {
    /// Checks the limits, naming the first bad field.
    pub fn validate(&self) -> StoreResult<()> {
        require_positive("stream_window_bytes", self.stream_window_bytes)
    }
}

/// Request limits held by [`super::CompositeStore`] and enforced by the RPCs
/// that use it (`WriteFileStream`), whatever the backend. `CompositeStore`'s
/// own write methods do not check them.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MetadataLimits {
    /// Largest file one `WriteFileStream` call accepts, in bytes.
    ///
    /// On a blob store without a native `put_blob_from_file`, `WriteFileStream`
    /// accepts at most the smaller of this cap and the [`UploadBudget`], because
    /// a larger upload could not be stored (see
    /// `CompositeStore::max_upload_bytes`).
    pub max_upload_bytes: u64,
}

impl Default for MetadataLimits {
    fn default() -> Self {
        Self {
            max_upload_bytes: DEFAULT_MAX_UPLOAD_BYTES,
        }
    }
}

impl MetadataLimits {
    /// Checks the limits, naming the first bad field.
    pub fn validate(&self) -> StoreResult<()> {
        require_positive("max_upload_bytes", self.max_upload_bytes)?;
        Ok(())
    }
}

/// A memory budget for upload data: a semaphore with one permit per byte,
/// together with its size.
///
/// The server uses one budget for `WriteFileStream` staging buffers,
/// `CompositeStore`'s inline reads of spilled files, and the default
/// `put_blob_from_file`. The unary `WriteFile` RPC, whose payload is already in
/// memory, does not use it. An upload larger than the whole budget spills to
/// disk, and then only a blob store with a native `put_blob_from_file` can
/// store it.
///
/// The size travels with the semaphore because a Tokio [`Semaphore`] cannot
/// report its total capacity. Without it, an upload larger than the budget
/// would wait forever for permits that never exist. Clones share the same
/// semaphore.
#[derive(Clone, Debug)]
pub struct UploadBudget {
    sem: Arc<Semaphore>,
    bytes: u64,
}

static GLOBAL_UPLOAD_BUDGET: LazyLock<UploadBudget> = LazyLock::new(|| UploadBudget {
    sem: Arc::new(Semaphore::new(DEFAULT_STREAM_MEMORY_BUDGET_BYTES)),
    bytes: DEFAULT_STREAM_MEMORY_BUDGET_BYTES as u64,
});

impl UploadBudget {
    /// Creates a budget of `bytes`, or `InvalidArgument` if `bytes` is zero or
    /// too large for a semaphore.
    pub fn try_new(bytes: usize) -> StoreResult<Self> {
        check_semaphore_budget("upload budget", bytes)?;
        Ok(Self {
            sem: Arc::new(Semaphore::new(bytes)),
            bytes: bytes as u64,
        })
    }

    /// The process-wide default budget, shared by every store that does not
    /// configure its own. This is the behaviour from before `BlobLimits`.
    #[must_use]
    pub fn global() -> Self {
        GLOBAL_UPLOAD_BUDGET.clone()
    }

    /// Size of the budget, in bytes.
    #[must_use]
    pub fn bytes(&self) -> u64 {
        self.bytes
    }

    /// Bytes of budget not taken right now.
    #[cfg(test)]
    pub(crate) fn available_bytes(&self) -> usize {
        self.sem.available_permits()
    }

    /// Whether `self` and `other` draw from the same semaphore.
    #[must_use]
    pub fn is_shared_with(&self, other: &UploadBudget) -> bool {
        Arc::ptr_eq(&self.sem, &other.sem)
    }

    /// Takes `size` bytes of budget if they are free now, without waiting.
    pub(crate) fn try_acquire(&self, size: usize) -> Option<OwnedSemaphorePermit> {
        let permits = u32::try_from(size).ok()?;
        self.sem.clone().try_acquire_many_owned(permits).ok()
    }

    /// Waits for `size` bytes of budget.
    ///
    /// Fails with `ResourceExhausted` at once, without waiting, if `size` is
    /// larger than the whole budget.
    pub(crate) async fn acquire(&self, size: u64) -> StoreResult<OwnedSemaphorePermit> {
        if size > self.bytes {
            return Err(StoreError::ResourceExhausted(format!(
                "blob size {size} exceeds the upload memory budget ({} bytes)",
                self.bytes
            )));
        }
        // `bytes` fits in a u32 (checked on construction), so `size` does too.
        let permits = u32::try_from(size).map_err(|_| {
            StoreError::ResourceExhausted(format!(
                "blob size {size} exceeds permit budget capacity"
            ))
        })?;
        self.sem
            .clone()
            .acquire_many_owned(permits)
            .await
            .map_err(|_| StoreError::ResourceExhausted("upload budget closed".to_string()))
    }
}

/// Checks a semaphore budget: positive, at most [`Semaphore::MAX_PERMITS`]
/// (Tokio panics above it), and at most `u32::MAX`, since permits are
/// acquired as a `u32`.
fn check_semaphore_budget(field: &str, bytes: usize) -> StoreResult<()> {
    require_positive(field, bytes as u64)?;
    let max = Semaphore::MAX_PERMITS.min(u32::MAX as usize);
    if bytes > max {
        return Err(StoreError::InvalidArgument(format!(
            "{field} ({bytes}) must not exceed {max}"
        )));
    }
    Ok(())
}

fn require_positive(field: &str, value: u64) -> StoreResult<()> {
    if value == 0 {
        return Err(StoreError::InvalidArgument(format!(
            "{field} must be positive"
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    #[test]
    fn defaults_match_the_previous_constants_and_validate() {
        let blob = BlobLimits::default();
        assert_eq!(blob.stream_window_bytes, 4 * 1024 * 1024);
        blob.validate().unwrap();
        assert_eq!(UploadBudget::global().bytes(), 256 * 1024 * 1024);

        let meta = MetadataLimits::default();
        assert_eq!(meta.max_upload_bytes, 512 * 1024 * 1024);
        meta.validate().unwrap();
    }

    #[test]
    fn zero_values_are_refused_with_the_field_name() {
        let err = BlobLimits {
            stream_window_bytes: 0,
        }
        .validate()
        .unwrap_err()
        .to_string();
        assert!(err.contains("stream_window_bytes"), "{err}");
        let err = MetadataLimits {
            max_upload_bytes: 0,
        }
        .validate()
        .unwrap_err()
        .to_string();
        assert!(err.contains("max_upload_bytes"), "{err}");
    }

    #[test]
    fn oversized_budgets_are_refused_instead_of_panicking() {
        assert!(
            UploadBudget::try_new(usize::MAX).is_err(),
            "a budget above Semaphore::MAX_PERMITS must be refused"
        );
        assert!(
            UploadBudget::try_new(0).is_err(),
            "a zero budget must be refused"
        );
    }

    #[tokio::test]
    async fn an_upload_larger_than_the_budget_fails_at_once() {
        let budget = UploadBudget::try_new(1024).unwrap();
        let acquired = tokio::time::timeout(Duration::from_secs(5), budget.acquire(1025))
            .await
            .expect("acquire must not wait for permits that never exist");
        assert!(
            matches!(acquired, Err(StoreError::ResourceExhausted(_))),
            "{acquired:?}"
        );
    }

    #[tokio::test]
    async fn clones_share_one_budget_and_instances_do_not() {
        let a = UploadBudget::try_new(1024).unwrap();
        let a_clone = a.clone();
        let held = a.acquire(1024).await.unwrap();
        // The clone sees the budget as fully used.
        let blocked = tokio::time::timeout(Duration::from_millis(50), a_clone.acquire(1)).await;
        assert!(blocked.is_err(), "clone must share the exhausted budget");

        // A separate instance has its own budget.
        assert!(
            a.is_shared_with(&a_clone),
            "clones must share one semaphore"
        );
        let b = UploadBudget::try_new(1024).unwrap();
        assert!(!a.is_shared_with(&b), "separate instances must not share");
        let _b_held = b.acquire(1024).await.unwrap();
        drop(held);
        let _a_again = a_clone.acquire(1).await.unwrap();
    }
}
