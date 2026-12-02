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

//! Client-side `jj_lib` storage and working-copy trait implementations backed by
//! remote jj-server gRPC services (`JjServerBackend`, `JjServerOpStore`,
//! `JjServerOpHeadsStore`, `JjServerIndexStore`, and `JjServerWorkingCopy`)
//! with optional local caching proxy routing via [`daemon_client`].
//!
//! # Authority and Crash-Safety Ordering
//! `jj_lib` transactions persist file blobs, symlinks, trees, and commits through
//! [`backend::JjServerBackend`] before writing `View` and `Operation` nodes via
//! [`op_store::JjServerOpStore`], advancing heads in
//! [`op_heads_store::JjServerOpHeadsStore`], updating the local index in
//! [`index_store::JjServerIndexStore`], and syncing checkout state in
//! [`working_copy::JjServerWorkingCopy`].
//!
//! # Concurrency and Merge Invariants
//! `JjServerOpHeadsStore` uses lock-free optimistic updates (`UpdateOpHeads`),
//! letting the server preserve sibling heads for 3-way view reconciliation on load.
//! `JjServerWorkingCopy` serializes remote workspace updates with `jj_server_sync.lock`.
//!
//! # Cross-Process and RPC Boundaries
//! Each store reads `.jj/repo/store/config.toml` (`server_url`, `repo_id`, optional
//! `project_id`), routes through [`daemon_client`] when enabled or pooled HTTP/2 gRPC
//! channels otherwise, and bridges `jj_lib`'s async traits via [`util::run_on_tokio`].

#![allow(
    clippy::large_enum_variant,
    clippy::result_large_err,
    clippy::type_complexity
)]

pub mod backend;
pub mod daemon_client;
pub mod git_bridge;
pub mod index_store;
pub mod op_heads_store;
pub mod op_store;
pub mod repo;
pub mod util;
pub mod working_copy;
pub mod write_batcher;

pub use repo::StoreFactoriesExt;
pub use write_batcher::{flush_all_staged_operations, flush_all_write_batches};
