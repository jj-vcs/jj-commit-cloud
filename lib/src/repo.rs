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

//! Extension trait registering JJ Server storage factories on `jj_lib::store_factories::StoreFactories`.
//!
//! # Authority and Crash-Safety Ordering
//! Registers [`JjServerBackend`], [`JjServerOpStore`], [`JjServerOpHeadsStore`],
//! and [`JjServerIndexStore`] under the `"jj_server"` type marker so `jj_lib`
//! opens server-backed workspaces alongside local `GitBackend` checkouts in one binary.
//!
//! # Concurrency and Merge Invariants
//! Factory closures construct stateless gRPC store handles sharing `jj_server_lib`'s pooled
//! multi-thread Tokio runtime and HTTP/2 channels.
//!
//! # Cross-Process and RPC Boundaries
//! Each factory reads `.jj/repo/store/config.toml` lazily on repository load without
//! opening network sockets for non-JJ-Server repositories.

use crate::backend::JjServerBackend;
use crate::index_store::JjServerIndexStore;
use crate::op_heads_store::JjServerOpHeadsStore;
use crate::op_store::JjServerOpStore;
use crate::util::JjServerConfig;
use crate::write_batcher::{is_batch_writes_enabled, shared_write_batcher};
use jj_lib::backend::{Backend, BackendLoadError};
use jj_lib::index_store::IndexStore;
use jj_lib::op_heads_store::OpHeadsStore;
use jj_lib::op_store::OpStore;
use jj_lib::store_factories::StoreFactories;

pub trait StoreFactoriesExt {
    fn add_jj_server(&mut self);
}

impl StoreFactoriesExt for StoreFactories {
    fn add_jj_server(&mut self) {
        self.add_backend(
            JjServerBackend::name(),
            Box::new(|_settings, store_path| {
                let config =
                    JjServerConfig::load_from_store(store_path).map_err(BackendLoadError)?;
                let mut backend = JjServerBackend::from_config(config.clone());
                if is_batch_writes_enabled() {
                    backend = backend.with_write_batcher(shared_write_batcher(
                        &config.server_url,
                        config.effective_project_id(),
                        &config.repo_id,
                    ));
                }
                Ok(Box::new(backend) as Box<dyn Backend>)
            }),
        );

        self.add_op_store(
            JjServerOpStore::name(),
            Box::new(|_settings, store_path, _root_op_data| {
                let config =
                    JjServerConfig::load_from_store(store_path).map_err(BackendLoadError)?;
                let mut op_store =
                    JjServerOpStore::new(config.repo_id.clone(), config.server_url.clone());
                if is_batch_writes_enabled() {
                    op_store = op_store.with_write_batcher(shared_write_batcher(
                        &config.server_url,
                        config.effective_project_id(),
                        &config.repo_id,
                    ));
                }
                Ok(Box::new(op_store) as Box<dyn OpStore>)
            }),
        );

        self.add_op_heads_store(
            JjServerOpHeadsStore::name(),
            Box::new(|_settings, store_path| {
                let config =
                    JjServerConfig::load_from_store(store_path).map_err(BackendLoadError)?;
                let mut op_heads_store =
                    JjServerOpHeadsStore::new(config.repo_id.clone(), config.server_url.clone());
                if is_batch_writes_enabled() {
                    op_heads_store = op_heads_store.with_write_batcher(shared_write_batcher(
                        &config.server_url,
                        config.effective_project_id(),
                        &config.repo_id,
                    ));
                }
                Ok(Box::new(op_heads_store) as Box<dyn OpHeadsStore>)
            }),
        );

        self.add_index_store(
            JjServerIndexStore::name(),
            Box::new(|settings, store_path| {
                let index_store =
                    JjServerIndexStore::load(settings, store_path).map_err(BackendLoadError)?;
                Ok(Box::new(index_store) as Box<dyn IndexStore>)
            }),
        );
    }
}
