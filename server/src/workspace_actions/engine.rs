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

//! In-process `jj_lib` repository loading and compare-and-swap publication for the
//! thin-client services.
//!
//! # Concurrency and Merge Invariants
//! [`RepoContext::load_at_single_head`] pins the op-heads store to the exact head snapshot it
//! read, so every `Transaction::commit` publishes through
//! `CompositeStore::compare_and_swap_op_heads_for_project` and fails with
//! [`StoreError::CasConflict`] if another writer (on any replica) advanced the heads first.
//! Divergent heads are merged with `RepoLoader::load_at_head` under the same CAS before a
//! caller's transaction starts. In-process writers to one repository additionally serialize
//! behind [`repo_write_mutex`] so they rarely lose the CAS to each other.
//!
//! # Cross-Process and RPC Boundaries
//! `ReadonlyRepo` and `Transaction` are `!Send`, so [`run_jj_blocking`] runs each request on
//! Tokio's blocking pool with the caller's gRPC deadline and metrics scoped into the future.
//! The `DefaultIndexStore` lives in a replica-local cache directory; it is rebuilt from the
//! operation log on demand and never holds authoritative state.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, LazyLock, Mutex};
use std::time::Duration;

use jj_lib::config::{ConfigLayer, ConfigSource, StackedConfig};
use jj_lib::default_index::DefaultIndexStore;
use jj_lib::op_heads_store::OpHeadsStore;
use jj_lib::op_store::{OpStore, OperationId};
use jj_lib::repo::{ReadonlyRepo, RepoLoader};
use jj_lib::settings::UserSettings;
use jj_lib::signing_factory::signer_from_settings;
use jj_lib::store::Store as JjStore;
use sha2::{Digest as _, Sha256};

use crate::auth::{CallerIdentity, CallerKind};
use crate::jj_lib_adapters::{
    OpWalkBudget, ServerBackend, ServerOpHeadsStore, ServerOpStore, ServerSubmoduleStore,
    ServerWorkspaceStore,
};
use crate::store::{CompositeStore, StoreError};

/// Upper bound on operation reads per request. Building a cold `DefaultIndexStore` walks the
/// whole operation log once, so this is far above the reconciler's interactive budget.
const MAX_WORKSPACE_OP_READS: usize = 1_000_000;

/// Attempts to publish one mutation before giving up with `ABORTED`.
pub(crate) const MAX_PUBLISH_ATTEMPTS: usize = 16;

static REPO_WRITE_LOCKS: LazyLock<Mutex<HashMap<String, std::sync::Weak<tokio::sync::Mutex<()>>>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

/// Returns the in-process async mutex serializing workspace mutations on `repo_id`.
pub(crate) fn repo_write_mutex(repo_id: &str) -> Arc<tokio::sync::Mutex<()>> {
    let mut locks = REPO_WRITE_LOCKS.lock().unwrap_or_else(|e| e.into_inner());
    locks.retain(|_, weak| weak.strong_count() > 0);
    if let Some(existing) = locks.get(repo_id).and_then(std::sync::Weak::upgrade) {
        return existing;
    }
    let fresh = Arc::new(tokio::sync::Mutex::new(()));
    locks.insert(repo_id.to_string(), Arc::downgrade(&fresh));
    fresh
}

/// Runs a `!Send` `jj_lib` future to completion on Tokio's blocking pool, propagating the
/// active gRPC deadline and metrics sink.
pub(crate) async fn run_jj_blocking<F, Fut, T>(f: F) -> Result<T, tonic::Status>
where
    F: FnOnce() -> Fut + Send + 'static,
    Fut: std::future::Future<Output = Result<T, tonic::Status>> + 'static,
    T: Send + 'static,
{
    let deadline = crate::resilience::current_rpc_deadline();
    let metrics = crate::resilience::current_rpc_metrics();
    let handle = tokio::runtime::Handle::current();
    let metrics_for_join = metrics.clone();
    let join = tokio::task::spawn_blocking(move || {
        handle.block_on(crate::resilience::with_rpc_context(deadline, metrics, f()))
    });
    match join.await {
        Ok(res) => res,
        Err(join_err) => {
            let panicked = crate::resilience::handle_join_error(
                "workspace actions worker",
                join_err,
                metrics_for_join.as_ref(),
            );
            Err(if panicked {
                tonic::Status::internal("internal server error")
            } else {
                tonic::Status::cancelled("workspace actions worker cancelled")
            })
        }
    }
}

/// Returns true when `err` (or any error in its source chain) is an operation-head
/// compare-and-swap conflict that the caller should retry against the new head.
pub(crate) fn is_cas_conflict(err: &(dyn std::error::Error + 'static)) -> bool {
    let mut cur: Option<&(dyn std::error::Error + 'static)> = Some(err);
    while let Some(e) = cur {
        if matches!(
            e.downcast_ref::<StoreError>(),
            Some(StoreError::CasConflict(_))
        ) {
            return true;
        }
        cur = e.source();
    }
    false
}

/// Bounded jittered backoff between CAS retries.
pub(crate) async fn cas_backoff(attempt: usize) {
    let base_ms = 5u64 << attempt.min(6);
    let jitter = rand::random::<u64>() % 10;
    tokio::time::sleep(Duration::from_millis(base_ms + jitter)).await;
}

pub(crate) fn backend_status(context: &str, err: impl std::fmt::Display) -> tonic::Status {
    tonic::Status::internal(format!("{context}: {err}"))
}

/// Author name and email that `jj_lib` stamps on commits and operations for `identity`.
pub(crate) fn author_for_identity(identity: Option<&CallerIdentity>) -> (String, String) {
    let Some(caller) = identity else {
        return (
            "jj-cc-server".to_string(),
            "jj-cc-server@localhost".to_string(),
        );
    };
    match caller.kind {
        CallerKind::OidcActor => {
            let name = caller
                .actor_name
                .clone()
                .filter(|s| !s.is_empty())
                .unwrap_or_else(|| caller.subject.clone());
            let space = caller
                .atespace
                .clone()
                .filter(|s| !s.is_empty())
                .unwrap_or_else(|| "default".to_string());
            let email = format!("{name}@{space}.actors.cloudjj.local");
            (name, email)
        }
        CallerKind::K8sServiceAccount => {
            // `system:serviceaccount:<namespace>:<name>`
            let mut parts = caller.subject.rsplitn(2, ':');
            let name = parts.next().unwrap_or_default().to_string();
            let namespace = parts
                .next()
                .and_then(|rest| rest.rsplit(':').next())
                .unwrap_or("default")
                .to_string();
            let email = format!("{name}@{namespace}.svc.cloudjj.local");
            (name, email)
        }
        CallerKind::OidcUser => {
            let email = if caller.subject.contains('@') {
                caller.subject.clone()
            } else {
                format!("{}@users.cloudjj.local", caller.subject)
            };
            (caller.subject.clone(), email)
        }
        CallerKind::StaticToken => (
            "jj-cc-server".to_string(),
            "jj-cc-server@localhost".to_string(),
        ),
    }
}

fn build_user_settings(
    author_name: &str,
    author_email: &str,
) -> Result<UserSettings, tonic::Status> {
    let mut config = StackedConfig::with_defaults();
    let mut layer = ConfigLayer::empty(ConfigSource::User);
    for (key, value) in [
        ("user.name", author_name),
        ("user.email", author_email),
        ("operation.hostname", "jj-cc-server"),
        ("operation.username", author_name),
    ] {
        layer
            .set_value(key, value)
            .map_err(|e| backend_status("build jj settings", e))?;
    }
    config.add_layer(layer);
    UserSettings::from_config_and_home_dir(config, None)
        .map_err(|e| backend_status("build jj settings", e))
}

/// Replica-local `DefaultIndexStore` directory for one repository.
pub(crate) fn repo_index_dir(index_root: &Path, project_id: &str, repo_id: &str) -> PathBuf {
    let mut hasher = Sha256::new();
    hasher.update(project_id.as_bytes());
    hasher.update([0u8]);
    hasher.update(repo_id.as_bytes());
    index_root.join(hex::encode(&hasher.finalize()[..16]))
}

/// Everything needed to construct `jj_lib` adapters for one repository and caller.
#[derive(Clone)]
pub(crate) struct RepoContext {
    pub store: Arc<CompositeStore>,
    pub project_id: String,
    pub repo_id: String,
    pub identity: Option<CallerIdentity>,
    pub index_root: PathBuf,
}

impl RepoContext {
    fn jj_store(&self, settings: &UserSettings) -> Result<Arc<JjStore>, tonic::Status> {
        let signer =
            signer_from_settings(settings).map_err(|e| backend_status("init jj signer", e))?;
        let merge_options = settings
            .merge_options()
            .map_err(|e| backend_status("init jj merge options", e))?;
        let backend = ServerBackend::with_project(
            self.store.clone(),
            self.repo_id.clone(),
            self.project_id.clone(),
        )
        .with_actor_identity(self.identity.clone());
        Ok(JjStore::new(Box::new(backend), signer, merge_options))
    }

    /// Builds a commit store without an operation log (for `Checkout`).
    pub fn standalone_store(&self) -> Result<Arc<JjStore>, tonic::Status> {
        let (name, email) = author_for_identity(self.identity.as_ref());
        let settings = build_user_settings(&name, &email)?;
        self.jj_store(&settings)
    }

    fn loader(&self, expected_heads: Vec<Vec<u8>>) -> Result<RepoLoader, tonic::Status> {
        let (name, email) = author_for_identity(self.identity.as_ref());
        let settings = build_user_settings(&name, &email)?;
        let jj_store = self.jj_store(&settings)?;
        let op_store: Arc<dyn OpStore> = Arc::new(ServerOpStore::with_project_id_and_budget(
            self.store.clone(),
            self.repo_id.clone(),
            self.project_id.clone(),
            OpWalkBudget::new(MAX_WORKSPACE_OP_READS),
        ));
        let op_heads_store: Arc<dyn OpHeadsStore> =
            Arc::new(ServerOpHeadsStore::with_expected_heads_for_project(
                self.store.clone(),
                self.repo_id.clone(),
                self.project_id.clone(),
                expected_heads,
            ));
        let index_dir = repo_index_dir(&self.index_root, &self.project_id, &self.repo_id);
        std::fs::create_dir_all(&index_dir)
            .map_err(|e| backend_status("create workspace index directory", e))?;
        let index_store = DefaultIndexStore::init(&index_dir)
            .map_err(|e| backend_status("init workspace index", e))?;
        Ok(RepoLoader::new(
            settings,
            jj_store,
            Arc::new(ServerWorkspaceStore),
            op_store,
            op_heads_store,
            Arc::new(index_store),
            Arc::new(ServerSubmoduleStore),
        ))
    }

    /// Loads the repository at its single operation head, first merging divergent heads with
    /// `jj_lib` under compare-and-swap. The returned repo's op-heads store is pinned to that
    /// head, so committing a transaction on it fails with a CAS conflict if the head moved.
    pub async fn load_at_single_head(&self) -> Result<Arc<ReadonlyRepo>, tonic::Status> {
        for attempt in 0..MAX_PUBLISH_ATTEMPTS {
            let heads = self
                .store
                .get_op_heads_for_project(&self.repo_id, &self.project_id)
                .await?;
            if heads.is_empty() {
                return Err(tonic::Status::internal(format!(
                    "repository {:?} has no operation heads",
                    self.repo_id
                )));
            }
            let loader = self.loader(heads.clone())?;
            if heads.len() == 1 {
                let op = loader
                    .load_operation(&OperationId::from_bytes(&heads[0]))
                    .await
                    .map_err(|e| backend_status("load operation head", e))?;
                return loader
                    .load_at(&op)
                    .await
                    .map_err(|e| backend_status("load repository", e));
            }
            match loader.load_at_head(None).await {
                Ok(_) => {}
                Err(err) if is_cas_conflict(&err) => cas_backoff(attempt).await,
                Err(err) => return Err(backend_status("merge divergent operation heads", err)),
            }
        }
        Err(tonic::Status::aborted(format!(
            "operation heads of repository {:?} kept changing; retry the request",
            self.repo_id
        )))
    }
}
