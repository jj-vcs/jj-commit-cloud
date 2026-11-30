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
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};
use std::sync::{Arc, LazyLock, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use jj_lib::config::{ConfigLayer, ConfigSource, StackedConfig};
use jj_lib::default_index::DefaultIndexStore;
use jj_lib::object_id::ObjectId as _;
use jj_lib::op_heads_store::{OpHeadsStore, OpHeadsStoreError, OpHeadsStoreLock};
use jj_lib::op_store::{OpStore, OperationId};
use jj_lib::repo::{ReadonlyRepo, RepoLoader};
use jj_lib::settings::UserSettings;
use jj_lib::signing_factory::signer_from_settings;
use jj_lib::store::Store as JjStore;
use lru::LruCache;
use sha2::{Digest as _, Sha256};

use crate::auth::{CallerIdentity, CallerKind};
use crate::jj_lib_adapters::{
    OpWalkBudget, ServerBackend, ServerOpHeadsStore, ServerOpHeadsStoreNoLock, ServerOpStore,
    ServerSubmoduleStore, ServerWorkspaceStore,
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

static BASE_JJ_CONFIG: LazyLock<StackedConfig> = LazyLock::new(StackedConfig::with_defaults);

static USER_SETTINGS_CACHE: LazyLock<Mutex<LruCache<(String, String), UserSettings>>> =
    LazyLock::new(|| Mutex::new(LruCache::new(NonZeroUsize::new(256).expect("non-zero"))));

fn build_user_settings(
    author_name: &str,
    author_email: &str,
) -> Result<UserSettings, tonic::Status> {
    let key = (author_name.to_string(), author_email.to_string());
    if let Some(cached) = USER_SETTINGS_CACHE
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .get(&key)
        .cloned()
    {
        return Ok(cached);
    }
    let mut config = BASE_JJ_CONFIG.clone();
    let mut layer = ConfigLayer::empty(ConfigSource::User);
    for (k, value) in [
        ("user.name", author_name),
        ("user.email", author_email),
        ("operation.hostname", "jj-cc-server"),
        ("operation.username", author_name),
    ] {
        layer
            .set_value(k, value)
            .map_err(|e| backend_status("build jj settings", e))?;
    }
    config.add_layer(layer);
    let settings = UserSettings::from_config_and_home_dir(config, None)
        .map_err(|e| backend_status("build jj settings", e))?;
    USER_SETTINGS_CACHE
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .put(key, settings.clone());
    Ok(settings)
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct RepoCacheKey {
    project_id: String,
    repo_id: String,
    op_id: Vec<u8>,
    author_name: String,
    author_email: String,
    actor_subject: Option<String>,
}

/// Bounded in-process cache of `Arc<ReadonlyRepo>` keyed by `(project_id, repo_id, op_id, caller)`.
/// Safe across multi-replica deployments because every load checks `get_op_heads_for_project`
/// first and only hits when there is a single head matching the cached `op_id`.
pub(crate) struct RepoCache {
    inner: Mutex<LruCache<RepoCacheKey, Arc<ReadonlyRepo>>>,
}

impl Default for RepoCache {
    fn default() -> Self {
        Self::new(512)
    }
}

impl RepoCache {
    pub(crate) fn new(capacity: usize) -> Self {
        let cap = NonZeroUsize::new(capacity.max(1)).expect("non-zero cache capacity");
        Self {
            inner: Mutex::new(LruCache::new(cap)),
        }
    }

    fn get(&self, key: &RepoCacheKey) -> Option<Arc<ReadonlyRepo>> {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(key)
            .cloned()
    }

    fn insert(&self, key: RepoCacheKey, repo: Arc<ReadonlyRepo>) {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .put(key, repo);
    }
}

/// `OpHeadsStore` for cached single-head repositories: `update_op_heads` performs an exact
/// compare-and-swap against `old_ids` passed by `Transaction::commit`, so consecutive
/// transactions on a cached `ReadonlyRepo` each CAS from their own base operation head.
struct CasOpHeadsStore {
    store: Arc<CompositeStore>,
    repo_id: String,
    project_id: String,
}

impl std::fmt::Debug for CasOpHeadsStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CasOpHeadsStore")
            .field("repo_id", &self.repo_id)
            .field("project_id", &self.project_id)
            .finish()
    }
}

#[async_trait]
impl OpHeadsStore for CasOpHeadsStore {
    fn name(&self) -> &str {
        "cas_op_heads_store"
    }

    async fn update_op_heads(
        &self,
        old_ids: &[OperationId],
        new_id: &OperationId,
    ) -> Result<(), OpHeadsStoreError> {
        let old_vec: Vec<Vec<u8>> = old_ids.iter().map(|id| id.as_bytes().to_vec()).collect();
        self.store
            .compare_and_swap_op_heads_for_project(
                &self.repo_id,
                &self.project_id,
                &old_vec,
                new_id.as_bytes(),
            )
            .await
            .map_err(|e| OpHeadsStoreError::Write {
                new_op_id: new_id.clone(),
                source: e.into(),
            })
    }

    async fn get_op_heads(&self) -> Result<Vec<OperationId>, OpHeadsStoreError> {
        let heads = self
            .store
            .get_op_heads_for_project(&self.repo_id, &self.project_id)
            .await
            .map_err(|e| OpHeadsStoreError::Read(e.into()))?;
        let mut out = Vec::with_capacity(heads.len());
        for raw in heads {
            if raw.len() != cc_common::OPERATION_ID_LENGTH {
                return Err(OpHeadsStoreError::Read(
                    StoreError::Corruption(format!(
                        "stored op_head in repo '{}' must be {} bytes (got {} bytes)",
                        self.repo_id,
                        cc_common::OPERATION_ID_LENGTH,
                        raw.len()
                    ))
                    .into(),
                ));
            }
            out.push(OperationId::from_bytes(&raw));
        }
        Ok(out)
    }

    async fn lock(&self) -> Result<Box<dyn OpHeadsStoreLock + '_>, OpHeadsStoreError> {
        Ok(Box::new(ServerOpHeadsStoreNoLock))
    }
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
    pub repo_cache: Arc<RepoCache>,
}

impl RepoContext {
    fn cache_key(&self, op_id: &[u8]) -> RepoCacheKey {
        let (author_name, author_email) = author_for_identity(self.identity.as_ref());
        RepoCacheKey {
            project_id: self.project_id.clone(),
            repo_id: self.repo_id.clone(),
            op_id: op_id.to_vec(),
            author_name,
            author_email,
            actor_subject: self.identity.as_ref().map(|id| id.subject.clone()),
        }
    }

    /// Caches a freshly published single-head `ReadonlyRepo` so the next request on this
    /// replica avoids reloading the operation, view, index, and store caches.
    pub fn cache_repo(&self, repo: &Arc<ReadonlyRepo>) {
        let key = self.cache_key(repo.op_id().as_bytes());
        self.repo_cache.insert(key, Arc::clone(repo));
    }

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

    fn loader(&self, expected_heads: Option<Vec<Vec<u8>>>) -> Result<RepoLoader, tonic::Status> {
        let (name, email) = author_for_identity(self.identity.as_ref());
        let settings = build_user_settings(&name, &email)?;
        let jj_store = self.jj_store(&settings)?;
        let op_store: Arc<dyn OpStore> = Arc::new(ServerOpStore::with_project_id_and_budget(
            self.store.clone(),
            self.repo_id.clone(),
            self.project_id.clone(),
            OpWalkBudget::new(MAX_WORKSPACE_OP_READS),
        ));
        let op_heads_store: Arc<dyn OpHeadsStore> = match expected_heads {
            Some(heads) => Arc::new(ServerOpHeadsStore::with_expected_heads_for_project(
                self.store.clone(),
                self.repo_id.clone(),
                self.project_id.clone(),
                heads,
            )),
            None => Arc::new(CasOpHeadsStore {
                store: self.store.clone(),
                repo_id: self.repo_id.clone(),
                project_id: self.project_id.clone(),
            }),
        };
        let index_dir = repo_index_dir(&self.index_root, &self.project_id, &self.repo_id);
        let index_store = if index_dir.join("segments").exists() {
            DefaultIndexStore::load(&index_dir)
        } else {
            std::fs::create_dir_all(&index_dir)
                .map_err(|e| backend_status("create workspace index directory", e))?;
            DefaultIndexStore::init(&index_dir)
                .map_err(|e| backend_status("init workspace index", e))?
        };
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
    /// `jj_lib` under compare-and-swap. The returned repo's op-heads store performs exact CAS
    /// against its transaction base head, so committing fails with a CAS conflict if another
    /// writer moved the head.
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
            if heads.len() == 1 {
                let key = self.cache_key(&heads[0]);
                if let Some(cached) = self.repo_cache.get(&key) {
                    return Ok(cached);
                }
                let loader = self.loader(None)?;
                let op = loader
                    .load_operation(&OperationId::from_bytes(&heads[0]))
                    .await
                    .map_err(|e| backend_status("load operation head", e))?;
                let repo = loader
                    .load_at(&op)
                    .await
                    .map_err(|e| backend_status("load repository", e))?;
                self.repo_cache.insert(key, Arc::clone(&repo));
                return Ok(repo);
            }
            let loader = self.loader(Some(heads))?;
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
