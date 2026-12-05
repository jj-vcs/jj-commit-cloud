// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Entrypoint and CLI wiring for the `jj-server` gRPC server.
//!
//! # Authority and Crash-Safety Ordering
//! Pairs a durable [`MetadataStore`] (`memory`, `sqlite`, `postgres`, or `spanner`) with a
//! content-addressed [`BlobStore`] (`memory`, `local`, `s3`, or `gcs`) inside [`CompositeStore`]
//! with `validate_dependencies` enabled before serving gRPC traffic. Refuses to start
//! `--store-type=spanner` or `--store-type=postgres` without an explicit blob store so metadata
//! never outlives throwaway in-memory blobs, warns when shared metadata pairs with local disk
//! blobs, and fails closed on Cloud Run (`K_SERVICE`) unless shared metadata and object storage
//! are configured without local peer blob directories.
//!
//! # Security and Network Boundaries
//! Wires [`ResilienceLayer`] outermost (panic unwind, `grpc-message` sanitization,
//! `x-request-id` correlation, and client/server-default deadline propagation) outside
//! [`MetricsLayer`] and [`ServerAuthLayer`] (static Bearer tokens, OIDC JWT verification,
//! Kubernetes `TokenReview`). Fails closed on empty or partial auth specs and
//! unauthenticated non-loopback `--host` and `--metrics-listen` binds (unless
//! `--allow-unauthenticated`), while keeping gRPC health probes and HTTP `/healthz`, `/statz`,
//! `/perfz`, and `/metrics` open for readiness and scraping (`jj_server.v1.Admin` gRPC on
//! `--metrics-listen` uses the server auth layer and the same 64 KiB HTTP/2 header limit).

use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use clap::{Parser, ValueEnum};
use tonic::transport::Server;
use tracing::{info, warn};
use tracing_subscriber::{layer::SubscriberExt, util::SubscriberInitExt};

use jj_server::auth::{
    AuthorizedStoreFactory, BearerAuthInterceptor, CommitTokenAuthority,
    DEFAULT_COMMIT_TOKEN_TTL_SECONDS, K8sTokenReviewConfig, MAX_COMMIT_TOKEN_TTL_SECONDS,
    OidcAuthConfig, ProjectAccessPolicy, ServerAuthConfig, ServerAuthLayer,
    enforce_bind_auth_policy, load_tokens_from_file, resolve_listen_addrs, scrub_tokens,
};
use jj_server::backend::{
    DEFAULT_STREAM_SPILL_BUDGET_BYTES, DEFAULT_WRITE_STREAM_SPILL_THRESHOLD_BYTES,
    JjServerBackendService, MAX_STREAM_FILE_BYTES,
};
use jj_server::metrics::{
    GRPC_HTTP2_MAX_HEADER_LIST_SIZE, Http2GrpcOnlyLayer, MetricsLayer, ServerMetrics,
    bind_and_serve_metrics_with_router,
};
use jj_server::op_store::JjServerOpStoreService;
use jj_server::reconcile_op_heads::ReconcileKillSwitch;
use jj_server::resilience::{
    DEFAULT_RPC_TIMEOUT_SECS, DEFAULT_STREAM_RPC_TIMEOUT_SECS, ResilienceLayer,
};
use jj_server::store::gcsblob::{normalize_bucket_identifiers, validate_gcs_endpoint};
use jj_server::store::postgresstore::postgres_url_has_password;
use jj_server::store::s3blob::{
    DEFAULT_S3_REGION, normalize_s3_bucket, parse_s3_peer_spec, redact_s3_peer_spec,
    validate_s3_endpoint, validate_s3_location_id,
};
use jj_server::store::{
    BlobStore, CompositeStore, CompositeStoreConfig, DEFAULT_STREAM_MEMORY_BUDGET_BYTES,
    GcsBlobStore, GcsConnectConfig, LocalFsBlobStore, MemoryBlobStore, MemoryMetadataStore,
    MetadataStore, PostgresConnectConfig, PostgresMetadataStore, ReplicatedBlobStore,
    ReplicatedBlobStoreConfig, S3BlobStore, S3ConnectConfig, SpannerConnectConfig,
    SpannerMetadataStore, SqliteMetadataStore, verify_git_blob_sha1,
};
use jj_server::workspace::JjServerWorkspaceService;
use jj_server::workspace_actions::{
    JjServerAdminService, JjServerWorkspacesService, WorkspacesConfig,
};
use jj_server_common::backend::backend_service_server::BackendServiceServer;
use jj_server_common::op_store::op_store_service_server::OpStoreServiceServer;
use jj_server_common::v1::admin_server::AdminServer;
use jj_server_common::v1::workspaces_server::WorkspacesServer;
use jj_server_common::workspace::workspace_service_server::WorkspaceServiceServer;

/// Metadata storage backend to run the server against.
#[derive(Copy, Clone, Debug, Eq, PartialEq, ValueEnum)]
enum StoreType {
    Memory,
    Sqlite,
    Postgres,
    Spanner,
}

/// Content-addressed blob storage backend.
#[derive(Copy, Clone, Debug, Eq, PartialEq, ValueEnum)]
enum BlobStoreType {
    Memory,
    Local,
    S3,
    Gcs,
}

/// Upper bound for `--inline-blob-threshold-bytes` (4 MiB), matching the streaming upload
/// spill threshold and staying well under Cloud Spanner's 10 MiB column limit.
const MAX_INLINE_BLOB_THRESHOLD_BYTES: usize = DEFAULT_WRITE_STREAM_SPILL_THRESHOLD_BYTES;

/// Default value for `--stream-spill-budget-mb` (1024 MiB = 1 GiB).
const DEFAULT_STREAM_SPILL_BUDGET_MB: u64 = DEFAULT_STREAM_SPILL_BUDGET_BYTES / (1024 * 1024);

/// Default value for `--stream-memory-budget-mb` (256 MiB).
const DEFAULT_STREAM_MEMORY_BUDGET_MB: u64 =
    DEFAULT_STREAM_MEMORY_BUDGET_BYTES as u64 / (1024 * 1024);

/// Default and upper bound for `--max-file-mb` (512 MiB), the per-file cap `backend.proto`
/// documents.
const MAX_FILE_MB: u64 = MAX_STREAM_FILE_BYTES / (1024 * 1024);

/// Lower bound for `--grpc-max-message-bytes` (1 MiB).
const MIN_GRPC_MAX_MESSAGE_BYTES: usize = 1024 * 1024;

/// Upper bound for `--grpc-max-message-bytes` (512 MiB), matching `MAX_STREAM_FILE_BYTES`.
const MAX_GRPC_MAX_MESSAGE_BYTES: usize = MAX_STREAM_FILE_BYTES as usize;

fn parse_inline_blob_threshold_bytes(raw: &str) -> Result<usize, String> {
    let value: usize = raw
        .parse()
        .map_err(|e| format!("invalid --inline-blob-threshold-bytes value '{raw}': {e}"))?;
    if value > MAX_INLINE_BLOB_THRESHOLD_BYTES {
        return Err(format!(
            "--inline-blob-threshold-bytes ({value}) exceeds maximum allowed value of \
             {MAX_INLINE_BLOB_THRESHOLD_BYTES} bytes (4 MiB)"
        ));
    }
    Ok(value)
}

fn parse_stream_spill_budget_mb(raw: &str) -> Result<u64, String> {
    let value: u64 = raw
        .parse()
        .map_err(|e| format!("invalid --stream-spill-budget-mb value '{raw}': {e}"))?;
    let fits_bytes = value.checked_mul(1024 * 1024).is_some();
    let fits_permits = value
        .checked_mul(1024)
        .is_some_and(|kib| kib <= tokio::sync::Semaphore::MAX_PERMITS as u64);
    if !fits_bytes || !fits_permits {
        return Err(format!(
            "--stream-spill-budget-mb ({value}) exceeds maximum supported spill budget"
        ));
    }
    Ok(value)
}

fn parse_stream_memory_budget_mb(raw: &str) -> Result<u64, String> {
    let value: u64 = raw
        .parse()
        .map_err(|e| format!("invalid --stream-memory-budget-mb value '{raw}': {e}"))?;
    // `0` together with `--stream-spill-budget-mb=0` would reject every non-empty upload.
    if value == 0 {
        return Err("--stream-memory-budget-mb must be at least 1".to_string());
    }
    // The budget is a semaphore with one permit per byte.
    let fits_permits = value
        .checked_mul(1024 * 1024)
        .is_some_and(|bytes| bytes <= tokio::sync::Semaphore::MAX_PERMITS as u64);
    if !fits_permits {
        return Err(format!(
            "--stream-memory-budget-mb ({value}) exceeds maximum supported memory budget"
        ));
    }
    Ok(value)
}

fn parse_max_file_mb(raw: &str) -> Result<u64, String> {
    let value: u64 = raw
        .parse()
        .map_err(|e| format!("invalid --max-file-mb value '{raw}': {e}"))?;
    if !(1..=MAX_FILE_MB).contains(&value) {
        return Err(format!(
            "--max-file-mb ({value}) must be between 1 and {MAX_FILE_MB}, the per-file cap \
             backend.proto documents"
        ));
    }
    Ok(value)
}

fn prepare_spill_dir(dir: &Path) -> Result<(), Box<dyn std::error::Error>> {
    match std::fs::metadata(dir) {
        Ok(meta) => {
            if !meta.is_dir() {
                return Err(format!(
                    "--spill-dir '{}' exists but is not a directory",
                    dir.display()
                )
                .into());
            }
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            std::fs::create_dir_all(dir)
                .map_err(|e| format!("failed to create --spill-dir '{}': {e}", dir.display()))?;
        }
        Err(e) => {
            return Err(format!("failed to inspect --spill-dir '{}': {e}", dir.display()).into());
        }
    }
    // Probe writability at startup so misconfigured mounts fail fast before serving traffic.
    let probe = tempfile::NamedTempFile::new_in(dir)
        .map_err(|e| format!("--spill-dir '{}' is not writable: {e}", dir.display()))?;
    drop(probe);
    Ok(())
}

// No Debug derive: `auth_tokens` and `commit_token_secret` hold secrets.
#[derive(Parser)]
#[command(name = "jj-server", about = "JJ Server")]
struct Args {
    /// Host interface to bind to
    #[arg(long, env = "HOST", default_value = "127.0.0.1")]
    host: String,

    /// Port to listen on (use 0 for ephemeral port assignment)
    #[arg(short, long, env = "PORT", default_value_t = 8080)]
    port: u16,

    /// Metadata storage backend type
    #[arg(long, env = "STORE_TYPE", value_enum, default_value_t = StoreType::Memory)]
    store_type: StoreType,

    /// Blob storage backend type (auto-detected from --gcs-bucket, --s3-bucket, --blob-path, and
    /// --store-type if omitted; required with --store-type=spanner or --store-type=postgres unless
    /// --gcs-bucket, --s3-bucket, or --blob-path is set)
    #[arg(long, env = "BLOB_STORE", value_enum)]
    blob_store: Option<BlobStoreType>,

    /// Maximum blob size in bytes stored inline inside MetadataStore (0 disables inlining;
    /// max 4 MiB)
    #[arg(
        long,
        env = "INLINE_BLOB_THRESHOLD_BYTES",
        default_value_t = 0,
        value_parser = parse_inline_blob_threshold_bytes
    )]
    inline_blob_threshold_bytes: usize,

    /// Opt-in capacity for the cross-request project/repository registration cache
    /// (single-replica only; must stay `0` on multi-replica deployments so replicas never
    /// serve stale deleted or re-registered repository bindings)
    #[arg(long, env = "SERVER_PROJECT_CACHE_ENTRIES", default_value_t = 0)]
    server_project_cache_entries: usize,

    /// Disk budget in MiB for temporary files spilled by `WriteFileStream` uploads (`0` rejects
    /// all disk spills). Also applied as a separate budget for background async write fan-out
    /// staging so foreground uploads stay isolated from fan-out, meaning peak `--spill-dir` usage
    /// can reach up to 2x this value when async write fan-out is enabled
    #[arg(
        long,
        env = "STREAM_SPILL_BUDGET_MB",
        default_value_t = DEFAULT_STREAM_SPILL_BUDGET_MB,
        value_parser = parse_stream_spill_budget_mb
    )]
    stream_spill_budget_mb: u64,

    /// Memory budget in MiB (at least 1) shared by all `WriteFileStream` uploads staged in RAM
    /// (up to the 4 MiB spill threshold each); an upload that does not fit spills to disk.
    /// Spilled uploads larger than the budget are not stored inline. The in-memory blob store
    /// keeps its own fixed 256 MiB budget for storing spilled uploads
    #[arg(
        long,
        env = "STREAM_MEMORY_BUDGET_MB",
        default_value_t = DEFAULT_STREAM_MEMORY_BUDGET_MB,
        value_parser = parse_stream_memory_budget_mb
    )]
    stream_memory_budget_mb: u64,

    /// Largest file in MiB (1 to 512) the server accepts through `WriteFile`,
    /// `WriteFileStream`, `WriteFiles` or `BatchWrite`; larger files fail with
    /// `RESOURCE_EXHAUSTED`. The blob store's own cap applies when it is lower
    #[arg(
        long,
        env = "MAX_FILE_MB",
        default_value_t = MAX_FILE_MB,
        value_parser = parse_max_file_mb
    )]
    max_file_mb: u64,

    /// Optional directory for temporary `WriteFileStream` upload spill files and large-blob
    /// async write fan-out staging files (defaults to the OS temp directory when unset)
    #[arg(long, env = "SPILL_DIR")]
    spill_dir: Option<PathBuf>,

    /// Path to SQLite database file (defaults to ~/.jj-server/jj_server.db)
    #[arg(long, env = "SQLITE_PATH")]
    sqlite_path: Option<PathBuf>,

    /// PostgreSQL connection URL (prefer `POSTGRES_URL` or fallback `DATABASE_URL` environment
    /// variables when embedding passwords; passing credentials on `--postgres-url` exposes them
    /// in process listings)
    #[arg(long, env = "POSTGRES_URL", hide_env_values = true)]
    postgres_url: Option<String>,

    /// Maximum PostgreSQL connection pool size
    #[arg(long, env = "POSTGRES_MAX_CONNS", default_value_t = 40)]
    postgres_max_conns: usize,

    /// Automatically apply `postgres_schema.sql` idempotently on startup (default: true)
    #[arg(
        long,
        env = "POSTGRES_AUTO_MIGRATE",
        default_value_t = true,
        default_missing_value = "true",
        num_args = 0..=1,
        action = clap::ArgAction::Set
    )]
    postgres_auto_migrate: bool,

    /// Optional PEM CA certificate bundle for PostgreSQL TLS verification (overrides `sslrootcert`;
    /// enforces TLS `verify-full` by default unless overridden by `sslmode=verify-ca` or `require`,
    /// and rejects `sslmode=disable`, `sslmode=prefer`, and Unix-domain socket hosts)
    #[arg(long, env = "POSTGRES_CA_CERT")]
    postgres_ca_cert: Option<PathBuf>,

    /// Root directory for local content-addressed blob storage
    #[arg(long, env = "BLOB_PATH")]
    blob_path: Option<PathBuf>,

    /// Optional logical location URI override for local blob store (e.g. gs://region-a)
    #[arg(long, env = "BLOB_LOCATION_ID")]
    blob_location_id: Option<String>,

    /// Optional peer local blob directories formatted as `<location_uri>=<dir_path>`
    #[arg(long, env = "LOCAL_PEER_BLOB_DIRS", value_delimiter = ',')]
    local_peer_blob_dirs: Vec<String>,

    /// Cloud Spanner database resource path (projects/<p>/instances/<i>/databases/<d>)
    #[arg(long, visible_alias = "spanner-db", env = "SPANNER_DATABASE")]
    spanner_database: Option<String>,

    /// Optional Spanner gRPC endpoint override (e.g. Spanner Omni or custom emulator URL)
    #[arg(long, env = "SPANNER_ENDPOINT")]
    spanner_endpoint: Option<String>,

    /// Optional Spanner HTTP/REST admin endpoint override for DDL auto-migration
    #[arg(long)]
    spanner_admin_endpoint: Option<String>,

    /// Automatically create missing Spanner database and apply spanner_schema.sql on startup
    #[arg(long, env = "SPANNER_AUTO_MIGRATE")]
    spanner_auto_migrate: bool,

    /// Target a local Cloud Spanner Emulator (allows plaintext endpoints and HTTP/1.0 REST DDL
    /// administration without setting SPANNER_EMULATOR_HOST)
    #[arg(long, env = "SPANNER_EMULATOR", default_value_t = false)]
    spanner_emulator: bool,

    /// Connect to a containerized Spanner Omni endpoint instead of managed Cloud Spanner
    #[arg(long)]
    spanner_omni: bool,

    /// Path to custom Root CA PEM file for Spanner Omni TLS verification
    #[arg(long)]
    spanner_omni_ca_cert: Option<PathBuf>,

    /// Path to client certificate PEM file for Spanner Omni mTLS authentication
    #[arg(long)]
    spanner_omni_client_cert: Option<PathBuf>,

    /// Path to client private key PEM file for Spanner Omni mTLS authentication
    #[arg(long)]
    spanner_omni_client_key: Option<PathBuf>,

    /// Primary Google Cloud Storage bucket (`my-bucket` or `gs://my-bucket`)
    #[arg(long, env = "GCS_BUCKET")]
    gcs_bucket: Option<String>,

    /// Optional comma-separated peer Cloud Storage buckets (`gs://peer` or `gs://peer=http://endpoint`)
    #[arg(long, env = "GCS_PEER_BUCKETS", value_delimiter = ',')]
    gcs_peer_buckets: Vec<String>,

    /// Optional Cloud Storage endpoint override (e.g. local emulator or VPC-SC endpoint)
    #[arg(long, env = "STORAGE_EMULATOR_HOST")]
    gcs_endpoint: Option<String>,

    /// Primary S3-compatible bucket (`my-bucket` or `s3://my-bucket`)
    #[arg(long, env = "S3_BUCKET")]
    s3_bucket: Option<String>,

    /// Optional S3-compatible endpoint override (e.g. `http://127.0.0.1:9000` for MinIO or R2/B2).
    /// When `--s3-location-id` is omitted in a multi-site deployment sharing a metadata store,
    /// each site's custom endpoint URL must be globally unique (do not reuse an internal hostname
    /// like `http://minio:9000` across distinct sites without setting `--s3-location-id`)
    #[arg(long, env = "S3_ENDPOINT")]
    s3_endpoint: Option<String>,

    /// Optional logical location ID override for the primary S3 blob store (e.g.
    /// `s3://site-a/jj-blobs`). Defaults to `s3://<bucket>` for standard AWS S3 or
    /// `s3://<authority>[<base_path>]/<bucket>` when `--s3-endpoint` is set. Required when
    /// multiple sites share a metadata store and reach distinct S3-compatible clusters under the
    /// same endpoint URL (such as `http://minio:9000`); otherwise `--s3-endpoint` must be
    /// globally unique per site
    #[arg(long, env = "S3_LOCATION_ID")]
    s3_location_id: Option<String>,

    /// AWS SigV4 signing region for S3-compatible object storage (falls back to `AWS_REGION`,
    /// `AWS_DEFAULT_REGION`, then `us-east-1`)
    #[arg(long, env = "S3_REGION")]
    s3_region: Option<String>,

    /// S3 access key ID (falls back to `AWS_ACCESS_KEY_ID`). To avoid leaking secrets via
    /// process argv listings, the paired S3 secret access key and optional temporary session
    /// token are read exclusively from environment variables (`S3_SECRET_ACCESS_KEY` /
    /// `AWS_SECRET_ACCESS_KEY` and `S3_SESSION_TOKEN` / `AWS_SESSION_TOKEN`) rather than CLI flags
    #[arg(long, env = "S3_ACCESS_KEY_ID", hide_env_values = true)]
    s3_access_key: Option<String>,

    /// Force S3 path-style addressing (`/<bucket>/<key>`); defaults to true when `--s3-endpoint` is set
    #[arg(
        long,
        env = "S3_PATH_STYLE",
        default_missing_value = "true",
        num_args = 0..=1,
        action = clap::ArgAction::Set
    )]
    s3_path_style: Option<bool>,

    /// Automatically create missing S3 bucket via `HEAD`/`PUT` on startup (defaults to true for `http://` endpoints)
    #[arg(
        long,
        env = "S3_AUTO_CREATE_BUCKET",
        default_missing_value = "true",
        num_args = 0..=1,
        action = clap::ArgAction::Set
    )]
    s3_auto_create_bucket: Option<bool>,

    /// Optional comma-separated peer S3 buckets (`s3://peer`, `s3://peer:region`,
    /// `s3://peer[:region]=http://endpoint`, or
    /// `<location_id>=s3://peer[:region]=http://endpoint`)
    #[arg(long, env = "S3_PEER_BUCKETS", value_delimiter = ',')]
    s3_peer_buckets: Vec<String>,

    /// Opt-in cross-request read-through LRU blob cache size in MiB (`0` disables cross-request
    /// blob caching by default; opt in for single-tenant runs). Setting a non-zero size wraps the
    /// blob store in ReplicatedBlobStore
    #[arg(long, env = "BLOB_CACHE_MB", default_value_t = 0)]
    blob_cache_mb: usize,

    /// Optional exact byte-level override for the opt-in cross-request LRU blob cache (`0`
    /// disables caching; cannot be combined with a non-zero --blob-cache-mb)
    #[arg(long, env = "BLOB_CACHE_BYTES")]
    blob_cache_bytes: Option<usize>,

    /// Retry window in milliseconds for metadata-confirmed blobs that no blob store returns yet
    /// (0 disables). Cloud Storage provides read-after-write consistency within a bucket, and peer
    /// fallback covers lag between buckets, so only object stores without read-after-write
    /// consistency need this
    #[arg(long, env = "GCS_REPLICATION_RETRY_MS", default_value_t = 0)]
    gcs_replication_retry_ms: u64,

    /// Best-effort asynchronous copy of uploaded blobs to configured peer buckets in the
    /// background. Writes are acknowledged once persisted to the primary bucket; background copies
    /// share a bounded task pool, are dropped with a warning when saturated, are not retried on
    /// failure, and are not persisted across server restarts
    #[arg(long, env = "GCS_ASYNC_WRITE_FANOUT")]
    gcs_async_write_fanout: bool,

    /// Optional Bearer token(s) required on gRPC requests (comma-separated; health checks stay
    /// open)
    #[arg(
        long = "auth-token",
        env = "JJ_SERVER_AUTH_TOKEN",
        value_delimiter = ',',
        hide_env_values = true
    )]
    auth_tokens: Vec<String>,

    /// Path to a file containing Bearer token(s) (newline- or comma-separated)
    #[arg(long = "auth-token-file", env = "JJ_SERVER_AUTH_TOKEN_FILE")]
    auth_token_file: Option<std::path::PathBuf>,

    /// Allow binding to a non-loopback `--host` or `--metrics-listen` without authentication
    /// (for example behind Cloud Run IAM, Identity-Aware Proxy, or an isolated container network)
    #[arg(long, env = "JJ_SERVER_ALLOW_UNAUTHENTICATED")]
    allow_unauthenticated: bool,

    /// Optional OIDC issuer URL for JWT authentication (e.g. `https://idp.ate-system.svc`).
    /// In Milestone 1, any token passing issuer, signature, and audience checks grants
    /// coarse-grained repository access, so the issuer and audience MUST be private to this
    /// deployment (do not use a public multi-tenant issuer with a shared audience)
    #[arg(long = "auth-oidc-issuer", env = "JJ_SERVER_AUTH_OIDC_ISSUER")]
    auth_oidc_issuer: Option<String>,

    /// Required deployment-private audience (`aud` claim) when `--auth-oidc-issuer` is set
    /// (e.g. `jj-server`). Must be scoped to this deployment because Milestone 1 grants
    /// coarse-grained repository access to any token verified for this issuer and audience
    #[arg(long = "auth-oidc-audience", env = "JJ_SERVER_AUTH_OIDC_AUDIENCE")]
    auth_oidc_audience: Option<String>,

    /// Optional explicit JWKS URI override (otherwise discovered via
    /// `<issuer>/.well-known/openid-configuration`)
    #[arg(long = "auth-oidc-jwks-uri", env = "JJ_SERVER_AUTH_OIDC_JWKS_URI")]
    auth_oidc_jwks_uri: Option<String>,

    /// Optional PEM CA certificate bundle for TLS verification against the OIDC issuer/JWKS
    #[arg(long = "auth-oidc-ca-cert", env = "JJ_SERVER_AUTH_OIDC_CA_CERT")]
    auth_oidc_ca_cert: Option<PathBuf>,

    /// Restrict OIDC actor JWT repository-scoped mutations (`RegisterRepository`,
    /// `DeleteRepository`, op-heads/ops/views, workspaces) to `<alnum>_<atespace>_<actorName>`
    /// repositories matching the actor's required `atespace` and `actorName` claims.
    /// This only confines OIDC actor tokens and does not protect an actor's repository from other
    /// authenticated identities (OIDC tokens without the `actor.ate.dev` claim, Kubernetes
    /// ServiceAccount tokens, or static Bearer tokens can still modify or delete it).
    /// Content-addressed project object writes (`WriteCommit`, `WriteTree`, `WriteFile`,
    /// `WriteFileStream`, `WriteSymlink`) and reads remain shared across agents in the same
    /// project for deduplication (per-project and per-repository RBAC is planned for M2)
    #[arg(
        long = "auth-enforce-actor-repo-suffix",
        env = "JJ_SERVER_AUTH_ENFORCE_ACTOR_REPO_SUFFIX"
    )]
    auth_enforce_actor_repo_suffix: bool,

    /// Optional Kubernetes API server URL (or full `tokenreviews` URL) for ServiceAccount
    /// `TokenReview` authentication (requires `--auth-k8s-tokenreview-aud`)
    #[arg(
        long = "auth-k8s-tokenreview-url",
        env = "JJ_SERVER_AUTH_K8S_TOKENREVIEW_URL"
    )]
    auth_k8s_tokenreview_url: Option<String>,

    /// Required deployment-private audience passed to Kubernetes `TokenReview` when
    /// `--auth-k8s-tokenreview-url` is set (e.g. `jj-server`); fail-closed so default
    /// cluster-wide ServiceAccount tokens cannot authenticate to JJ Server
    #[arg(
        long = "auth-k8s-tokenreview-aud",
        env = "JJ_SERVER_AUTH_K8S_TOKENREVIEW_AUD"
    )]
    auth_k8s_tokenreview_aud: Option<String>,

    /// Optional PEM CA certificate bundle for TLS verification against the Kubernetes API server
    #[arg(long = "auth-k8s-ca-cert", env = "JJ_SERVER_AUTH_K8S_CA_CERT")]
    auth_k8s_ca_cert: Option<PathBuf>,

    /// Optional path to projected ServiceAccount token used to authenticate `TokenReview` requests
    #[arg(
        long = "auth-k8s-sa-token-file",
        env = "JJ_SERVER_AUTH_K8S_SA_TOKEN_FILE"
    )]
    auth_k8s_sa_token_file: Option<PathBuf>,

    /// Optional comma-separated allowlist of Kubernetes ServiceAccounts (`<namespace>/<name>` or
    /// `system:serviceaccount:<namespace>:<name>`) permitted via `TokenReview` (omit to allow any
    /// authenticated ServiceAccount; empty or blank values fail closed)
    #[arg(
        long = "auth-k8s-allowed-service-accounts",
        env = "JJ_SERVER_AUTH_K8S_ALLOWED_SERVICE_ACCOUNTS"
    )]
    auth_k8s_allowed_service_accounts: Option<Vec<String>>,

    /// Optional shared HMAC-SHA256 secret (>= 16 bytes) for verifying `jjscs1.*` commit-scoped
    /// read-only tokens presented via `x-jj-server-commit-token` or `Authorization: Bearer`
    #[arg(
        long = "commit-token-secret",
        env = "JJ_SERVER_COMMIT_TOKEN_SECRET",
        hide_env_values = true
    )]
    commit_token_secret: Option<String>,

    /// Optional file containing the HMAC-SHA256 secret for `jjscs1.*` commit-scoped read-only
    /// tokens (used when `--commit-token-secret` is unset)
    #[arg(
        long = "commit-token-secret-file",
        env = "JJ_SERVER_COMMIT_TOKEN_SECRET_FILE"
    )]
    commit_token_secret_file: Option<PathBuf>,

    /// Default TTL in seconds for minted `jjscs1.*` commit-scoped tokens (1..=86400)
    #[arg(
        long = "commit-token-ttl-secs",
        env = "JJ_SERVER_COMMIT_TOKEN_TTL_SECONDS",
        default_value_t = DEFAULT_COMMIT_TOKEN_TTL_SECONDS,
        value_parser = parse_commit_token_ttl_secs
    )]
    commit_token_ttl_secs: u64,

    /// Optional per-project Kubernetes ServiceAccount allowlist (`<project>=<sa1>,<sa2>;...`,
    /// where `<project>` may be `*` and `<sa>` is `system:serviceaccount:<ns>:<name>` or
    /// `<ns>/<name>`). When unset, per-project SA filtering is disabled.
    #[arg(long = "project-sa-allowlist", env = "JJ_SERVER_PROJECT_SA_ALLOWLIST")]
    project_sa_allowlist: Option<String>,

    /// Optional HTTP/h2c listen address for unauthenticated observability endpoints
    /// (`/healthz`, `/statz`, `/perfz`, `/metrics`, plus loopback-only `POST /perfz/reset`)
    /// and authenticated `jj_server.v1.Admin` gRPC (64 KiB HTTP/2 header limit matching the main
    /// gRPC port; non-loopback binds fail closed without auth unless `--allow-unauthenticated`),
    /// e.g. `127.0.0.1:9090` (disabled when unset or blank)
    #[arg(long, env = "METRICS_LISTEN")]
    metrics_listen: Option<String>,

    /// Maximum gRPC message size in bytes (1 MiB to 512 MiB; default 64 MiB). Large unary
    /// payloads buffer in server RAM outside the streaming memory/spill budget, so raise this
    /// with care (for example `268435456` for 256 MiB). Unary `WriteFile` remains capped at the
    /// per-file blob limit (up to 512 MiB).
    #[arg(
        long = "grpc-max-message-bytes",
        env = "GRPC_MAX_MESSAGE_BYTES",
        default_value_t = jj_server_common::MAX_GRPC_MESSAGE_BYTES,
        value_parser = parse_grpc_max_message_bytes
    )]
    grpc_max_message_bytes: usize,

    /// Optional comma-separated repository IDs whose server-side op-head reconciliation is
    /// bypassed (`ReconcileOpHeads` returns `client_resolution_required = true` with active
    /// heads on divergence, while `UpdateOpHeads` and `PublishOperation` remain enabled so CLI
    /// reads and off-server recovery stay available). Static overrides match by `repo_id`
    /// (deleting and recreating a repo with the same `repo_id` inherits the override until
    /// restart). Applied at startup; live reload / runtime toggling is planned for a follow-up
    #[arg(long, env = "RECONCILE_BYPASS_REPOS", value_delimiter = ',')]
    reconcile_bypass_repos: Vec<String>,

    /// Optional comma-separated repository IDs placed in quarantine (`ReconcileOpHeads`,
    /// `UpdateOpHeads`, and `PublishOperation` fail closed with non-retryable
    /// `FAILED_PRECONDITION` to halt merge storms and block new divergent heads). Intentionally
    /// causes a full `jj` client outage for that repo (including read commands such as `jj log`
    /// and `jj st`, while raw `GetOpHeads` remains unaffected); use `--reconcile-bypass-repos`
    /// when CLI reads or recovery must stay available. Static overrides match by `repo_id`
    /// (deleting and recreating a repo with the same `repo_id` inherits the override until
    /// restart). Applied at startup; live reload / runtime toggling is planned for a follow-up
    #[arg(long, env = "RECONCILE_QUARANTINE_REPOS", value_delimiter = ',')]
    reconcile_quarantine_repos: Vec<String>,

    /// Default server-side deadline in seconds for unary gRPC RPCs when the client does not
    /// supply a shorter `grpc-timeout` (`0` disables the server default)
    #[arg(
        long,
        env = "DEFAULT_RPC_TIMEOUT_SECS",
        default_value_t = DEFAULT_RPC_TIMEOUT_SECS
    )]
    default_rpc_timeout_secs: u64,

    /// Default server-side deadline in seconds for streaming gRPC RPCs (`ReadFile` and
    /// `WriteFileStream`) when the client does not supply a shorter `grpc-timeout` (`0`
    /// disables the server default)
    #[arg(
        long,
        env = "DEFAULT_STREAM_RPC_TIMEOUT_SECS",
        default_value_t = DEFAULT_STREAM_RPC_TIMEOUT_SECS
    )]
    default_stream_rpc_timeout_secs: u64,

    /// Apply metadata store schema migrations idempotently and exit 0 without binding gRPC/HTTP
    /// listeners, preparing `--spill-dir`, or connecting to a blob store (for Kubernetes
    /// migration Jobs)
    #[arg(long, env = "MIGRATE_ONLY", default_value_t = false)]
    migrate_only: bool,

    /// Replica-local cache directory for thin-client (`jj_server.v1.Workspaces`) commit indexes.
    /// Holds no authoritative state and is rebuilt from the operation log on demand (defaults
    /// to a per-process directory under the system temp directory)
    #[arg(long, env = "JJ_SERVER_WORKSPACES_INDEX_DIR")]
    workspaces_index_dir: Option<PathBuf>,

    /// Opt-in capacity of the per-caller single-head `ReadonlyRepo` LRU cache in
    /// `jj_server.v1.Workspaces` (default `0`, keeping server caches per-request by default)
    #[arg(
        long = "workspaces-repo-cache-entries",
        env = "JJ_SERVER_WORKSPACES_REPO_CACHE_ENTRIES",
        default_value_t = 0
    )]
    workspaces_repo_cache_entries: usize,
}

fn build_reconcile_kill_switch(args: &Args) -> Result<ReconcileKillSwitch, String> {
    ReconcileKillSwitch::try_from_repo_lists(
        &args.reconcile_bypass_repos,
        &args.reconcile_quarantine_repos,
    )
}

fn parse_k8s_allowed_service_accounts(
    raw_groups: Option<Vec<String>>,
) -> Result<Vec<String>, String> {
    let Some(groups) = raw_groups else {
        return Ok(Vec::new());
    };
    if groups.is_empty() {
        return Err(
            "--auth-k8s-allowed-service-accounts (or JJ_SERVER_AUTH_K8S_ALLOWED_SERVICE_ACCOUNTS) \
             must not be empty or whitespace; unset it to disable"
                .to_string(),
        );
    }
    let mut entries = Vec::new();
    for group in groups {
        if group.bytes().any(|b| b.is_ascii_control()) || group.chars().any(char::is_control) {
            return Err("--auth-k8s-allowed-service-accounts (or \
                 JJ_SERVER_AUTH_K8S_ALLOWED_SERVICE_ACCOUNTS) must not contain control characters"
                .to_string());
        }
        if group.trim().is_empty() {
            return Err("--auth-k8s-allowed-service-accounts (or \
                 JJ_SERVER_AUTH_K8S_ALLOWED_SERVICE_ACCOUNTS) must not be empty or whitespace; \
                 unset it to disable"
                .to_string());
        }
        for segment in group.split(',') {
            let trimmed = segment.trim();
            if trimmed.is_empty() {
                return Err("--auth-k8s-allowed-service-accounts (or \
                     JJ_SERVER_AUTH_K8S_ALLOWED_SERVICE_ACCOUNTS) must not contain empty or \
                     whitespace entries"
                    .to_string());
            }
            entries.push(trimmed.to_string());
        }
    }
    Ok(entries)
}

fn resolve_blob_cache_capacity_bytes(
    blob_cache_mb: usize,
    blob_cache_bytes: Option<usize>,
) -> Result<usize, String> {
    if blob_cache_mb > 0 && blob_cache_bytes.is_some() {
        return Err(
            "cannot set both --blob-cache-mb (BLOB_CACHE_MB) and --blob-cache-bytes \
             (BLOB_CACHE_BYTES)"
                .to_string(),
        );
    }
    if let Some(bytes) = blob_cache_bytes {
        return Ok(bytes);
    }
    blob_cache_mb
        .checked_mul(1024 * 1024)
        .ok_or_else(|| format!("--blob-cache-mb ({blob_cache_mb}) overflows usize byte capacity"))
}

fn is_storage_emulator_env_endpoint(
    endpoint: Option<&str>,
    storage_emulator_env: Option<&str>,
) -> bool {
    matches!(
        (endpoint, storage_emulator_env),
        (Some(ep), Some(env_ep)) if !env_ep.trim().is_empty() && ep.trim() == env_ep.trim()
    )
}

/// Disables inner Cloud Storage or S3 retries on initial read and probe requests only when
/// `ReplicatedBlobStore` will actively own peer failover or visibility retries. Primary upload
/// retries (and Cloud Storage mid-stream download resume) remain active in all modes.
/// Single-bucket cache-only wrapping performs zero replication retries, so keeping initial read
/// retries enabled on the inner client preserves a single retry owner.
fn should_disable_primary_read_retries(has_distinct_peer: bool, replication_retry_ms: u64) -> bool {
    has_distinct_peer || replication_retry_ms > 0
}

/// Refuses to bind `--metrics-listen` to a non-loopback interface without authentication unless
/// `--allow-unauthenticated` is set, because `--metrics-listen` also serves `jj_server.v1.Admin`
/// gRPC (`RegisterProject`, `DeleteRepository`, `MirrorTree`, `GetStats`).
fn enforce_metrics_listen_auth_policy(
    metrics_listen_addr: Option<std::net::SocketAddr>,
    auth_enabled: bool,
    allow_unauthenticated: bool,
) -> Result<(), String> {
    let Some(addr) = metrics_listen_addr else {
        return Ok(());
    };
    enforce_bind_auth_policy(&addr.ip().to_string(), auth_enabled, allow_unauthenticated)
        .map_err(|err| format!("--metrics-listen '{addr}' serves jj_server.v1.Admin gRPC: {err}"))
}

fn parse_grpc_max_message_bytes(raw: &str) -> Result<usize, String> {
    let bytes: usize = raw
        .trim()
        .parse()
        .map_err(|_| format!("invalid --grpc-max-message-bytes value {raw:?}"))?;
    validate_grpc_max_message_bytes(bytes)
}

fn validate_grpc_max_message_bytes(bytes: usize) -> Result<usize, String> {
    if !(MIN_GRPC_MAX_MESSAGE_BYTES..=MAX_GRPC_MAX_MESSAGE_BYTES).contains(&bytes) {
        return Err(format!(
            "--grpc-max-message-bytes ({bytes}) must be in \
             {MIN_GRPC_MAX_MESSAGE_BYTES}..={MAX_GRPC_MAX_MESSAGE_BYTES} (1 MiB to 512 MiB)"
        ));
    }
    Ok(bytes)
}

fn parse_commit_token_ttl_secs(raw: &str) -> Result<u64, String> {
    let secs: u64 = raw
        .trim()
        .parse()
        .map_err(|_| format!("invalid --commit-token-ttl-secs value {raw:?}"))?;
    validate_commit_token_ttl_secs(secs)
}

fn validate_commit_token_ttl_secs(secs: u64) -> Result<u64, String> {
    if secs == 0 || secs > MAX_COMMIT_TOKEN_TTL_SECONDS as u64 {
        return Err(format!(
            "--commit-token-ttl-secs ({secs}) must be in 1..={MAX_COMMIT_TOKEN_TTL_SECONDS}"
        ));
    }
    Ok(secs)
}

struct ScrubOnDrop(Option<String>);

impl Drop for ScrubOnDrop {
    fn drop(&mut self) {
        if let Some(raw) = self.0.take() {
            let mut secrets = vec![raw];
            scrub_tokens(&mut secrets);
        }
    }
}

fn build_commit_token_authority(
    secret: ScrubOnDrop,
    secret_file: Option<PathBuf>,
    default_ttl_secs: u64,
) -> Result<CommitTokenAuthority, String> {
    validate_commit_token_ttl_secs(default_ttl_secs).and_then(|ttl_secs| {
        require_non_blank_path(
            secret_file,
            "--commit-token-secret-file",
            "JJ_SERVER_COMMIT_TOKEN_SECRET_FILE",
        )
        .and_then(|path| {
            CommitTokenAuthority::from_secret_or_file(
                secret.0.as_deref(),
                path.as_deref(),
                ttl_secs,
            )
        })
    })
}

fn resolve_project_access_policy(
    raw_allowlist: Option<String>,
    k8s_tokenreview_enabled: bool,
) -> Result<Option<ProjectAccessPolicy>, String> {
    match raw_allowlist {
        Some(raw) => {
            if !k8s_tokenreview_enabled {
                return Err(
                    "--project-sa-allowlist (JJ_SERVER_PROJECT_SA_ALLOWLIST) requires \
                     --auth-k8s-tokenreview-url to be configured"
                        .to_string(),
                );
            }
            Ok(Some(ProjectAccessPolicy::parse(&raw)?))
        }
        None => Ok(None),
    }
}

fn default_server_data_dir() -> PathBuf {
    std::env::home_dir()
        .unwrap_or_else(|| PathBuf::from("."))
        .join(".jj-server")
}

#[derive(Clone, Debug, Eq, PartialEq)]
enum ResolvedBlobStore {
    Memory,
    Local(PathBuf),
    Gcs,
    S3,
}

fn resolve_blob_store(
    store_type: StoreType,
    resolved_sqlite_path: &Path,
    blob_store: Option<BlobStoreType>,
    has_gcs_bucket: bool,
    has_s3_bucket: bool,
    blob_path: Option<&Path>,
    default_data_dir: &Path,
) -> Result<ResolvedBlobStore, &'static str> {
    let sqlite_is_memory =
        store_type == StoreType::Sqlite && resolved_sqlite_path == Path::new(":memory:");
    let effective_blob_store = match blob_store {
        Some(explicit) => explicit,
        None => {
            if has_gcs_bucket && has_s3_bucket {
                return Err(
                    "both --gcs-bucket and --s3-bucket are set; pass --blob-store explicitly",
                );
            } else if has_gcs_bucket {
                BlobStoreType::Gcs
            } else if has_s3_bucket {
                BlobStoreType::S3
            } else if blob_path.is_some() {
                BlobStoreType::Local
            } else {
                match store_type {
                    StoreType::Memory => BlobStoreType::Memory,
                    StoreType::Sqlite if sqlite_is_memory => BlobStoreType::Memory,
                    // Spanner and Postgres startup reject a missing explicit blob store above,
                    // so those arms are unreachable without explicit flags.
                    StoreType::Sqlite | StoreType::Spanner | StoreType::Postgres => {
                        BlobStoreType::Local
                    }
                }
            }
        }
    };
    Ok(match effective_blob_store {
        BlobStoreType::Memory => ResolvedBlobStore::Memory,
        BlobStoreType::Local => {
            let blob_root = blob_path.map(Path::to_path_buf).unwrap_or_else(|| {
                if store_type == StoreType::Sqlite && !sqlite_is_memory {
                    let mut p = resolved_sqlite_path.as_os_str().to_os_string();
                    p.push(".blobs");
                    PathBuf::from(p)
                } else {
                    default_data_dir.join("blobs")
                }
            });
            ResolvedBlobStore::Local(blob_root)
        }
        BlobStoreType::Gcs => ResolvedBlobStore::Gcs,
        BlobStoreType::S3 => ResolvedBlobStore::S3,
    })
}

/// Fails closed on Cloud Run (`K_SERVICE` set and non-empty) unless shared metadata (`spanner`
/// or `postgres`) is paired with shared object storage (`gcs` or `s3`) and no local peer blob
/// directories (`LOCAL_PEER_BLOB_DIRS`) are configured, so deploying either the default SQLite
/// image or a custom image with `STORE_TYPE` unset never silently runs ephemeral storage.
fn validate_cloud_run_storage(
    k_service: Option<&std::ffi::OsStr>,
    store_type: StoreType,
    resolved_blob_store: &ResolvedBlobStore,
    has_local_peer_blob_dirs: bool,
) -> Result<(), String> {
    let on_cloud_run = k_service.is_some_and(|v| !v.to_string_lossy().trim().is_empty());
    if !on_cloud_run {
        return Ok(());
    }
    let shared_metadata = matches!(store_type, StoreType::Spanner | StoreType::Postgres);
    let shared_blobs = matches!(
        resolved_blob_store,
        ResolvedBlobStore::Gcs | ResolvedBlobStore::S3
    );
    if !shared_metadata || !shared_blobs || has_local_peer_blob_dirs {
        return Err(
            "Cloud Run environment detected (K_SERVICE is set), which cannot safely run SQLite, \
             in-memory storage, or local filesystem blobs (including LOCAL_PEER_BLOB_DIRS) \
             because container memory and disk are ephemeral and isolated per instance. Configure \
             shared storage instead: set STORE_TYPE=spanner (with SPANNER_DATABASE) or \
             STORE_TYPE=postgres (with POSTGRES_URL / DATABASE_URL) paired with GCS_BUCKET or \
             S3_BUCKET."
                .to_string(),
        );
    }
    Ok(())
}

/// Returns a prominent startup warning when shared metadata (`spanner` or `postgres`) is paired
/// with a local filesystem blob store (`--blob-path` / `--blob-store=local`) or local peer blob
/// directories (`--local-peer-blob-dirs` / `LOCAL_PEER_BLOB_DIRS`).
fn local_blob_with_shared_metadata_warning(
    store_type: StoreType,
    resolved_blob_store: &ResolvedBlobStore,
    has_local_peer_blob_dirs: bool,
) -> Option<String> {
    let store_label = match store_type {
        StoreType::Spanner => "Cloud Spanner",
        StoreType::Postgres => "PostgreSQL",
        StoreType::Memory | StoreType::Sqlite => return None,
    };
    let (subject, verb) = match (resolved_blob_store, has_local_peer_blob_dirs) {
        (ResolvedBlobStore::Local(blob_root), true) => (
            format!(
                "Local filesystem blob store ({}) and --local-peer-blob-dirs (LOCAL_PEER_BLOB_DIRS)",
                blob_root.display()
            ),
            "are",
        ),
        (ResolvedBlobStore::Local(blob_root), false) => (
            format!("Local filesystem blob store ({})", blob_root.display()),
            "is",
        ),
        (_, true) => (
            "Local peer blob directories (--local-peer-blob-dirs / LOCAL_PEER_BLOB_DIRS)"
                .to_string(),
            "are",
        ),
        (_, false) => return None,
    };
    Some(format!(
        "{subject} {verb} paired with {store_label} metadata. Local filesystem blobs are only safe \
         on single-replica deployments backed by a persistent volume; other replicas or ephemeral \
         restarts will lose access to blobs referenced in {store_label}. Configure shared object \
         storage with --gcs-bucket (GCS_BUCKET) or --s3-bucket (S3_BUCKET) for multi-replica or \
         cloud deployments."
    ))
}

fn build_spanner_connect_config(
    args: &Args,
    database: String,
    emulator_host_env: Option<&str>,
    emulator_rest_host_env: Option<&str>,
) -> Result<SpannerConnectConfig, String> {
    let has_tls_certs = args.spanner_omni_ca_cert.is_some()
        || args.spanner_omni_client_cert.is_some()
        || args.spanner_omni_client_key.is_some();
    let tls_or_omni = args.spanner_omni || has_tls_certs;
    let emulator_host = emulator_host_env
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToOwned::to_owned);
    let emulator_rest_host = emulator_rest_host_env
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToOwned::to_owned);
    let emulator = !tls_or_omni
        && (args.spanner_emulator || emulator_host.is_some() || emulator_rest_host.is_some());
    let endpoint = args
        .spanner_endpoint
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToOwned::to_owned)
        .or(if emulator { emulator_host } else { None });
    let admin_endpoint = args
        .spanner_admin_endpoint
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToOwned::to_owned)
        .or(if emulator { emulator_rest_host } else { None });

    if emulator && endpoint.is_none() {
        return Err(
            "Spanner emulator mode requires a data endpoint: set --spanner-endpoint \
             (SPANNER_ENDPOINT) or SPANNER_EMULATOR_HOST (for example 127.0.0.1:9010)"
                .to_string(),
        );
    }

    Ok(SpannerConnectConfig {
        database,
        endpoint,
        admin_endpoint,
        omni: args.spanner_omni,
        omni_ca_cert: args.spanner_omni_ca_cert.clone(),
        omni_client_cert: args.spanner_omni_client_cert.clone(),
        omni_client_key: args.spanner_omni_client_key.clone(),
        auto_migrate: args.spanner_auto_migrate,
        emulator,
    })
}

const DEFAULT_LOG_FILTER: &str = "jj_server=info,audit=info";
const DEFAULT_AUDIT_DIRECTIVE: &str = "audit=info";

/// Returns `true` when `spec` already contains a top-level `RUST_LOG` directive configuring the
/// `audit` target (`audit`, `audit=...`, or `audit[...]`), ignoring unrelated targets such as
/// `my_audit=...`, child targets such as `audit::sub=...`, and span fields inside `[...]`/`{...}`.
fn rust_log_mentions_audit_target(spec: &str) -> bool {
    let mut bracket_depth = 0usize;
    let mut brace_depth = 0usize;
    let mut in_quotes = false;
    let mut escaped = false;
    let mut start = 0usize;

    let is_audit_directive = |raw: &str| {
        let d = raw.trim();
        d == "audit" || d.starts_with("audit=") || d.starts_with("audit[")
    };

    for (idx, ch) in spec.char_indices() {
        if in_quotes {
            if escaped {
                escaped = false;
            } else if ch == '\\' {
                escaped = true;
            } else if ch == '"' {
                in_quotes = false;
            }
            continue;
        }
        match ch {
            '"' => in_quotes = true,
            '[' => bracket_depth += 1,
            ']' => bracket_depth = bracket_depth.saturating_sub(1),
            '{' => brace_depth += 1,
            '}' => brace_depth = brace_depth.saturating_sub(1),
            ',' if bracket_depth == 0 && brace_depth == 0 => {
                if is_audit_directive(&spec[start..idx]) {
                    return true;
                }
                start = idx + 1;
            }
            _ => {}
        }
    }
    is_audit_directive(&spec[start..])
}

fn build_env_filter(rust_log: Option<&str>) -> tracing_subscriber::EnvFilter {
    let Some(spec) = rust_log.map(str::trim).filter(|s| {
        !s.trim_matches(|c: char| c.is_whitespace() || c == ',')
            .is_empty()
    }) else {
        return tracing_subscriber::EnvFilter::new(DEFAULT_LOG_FILTER);
    };
    match tracing_subscriber::EnvFilter::try_new(spec) {
        Ok(filter) => {
            if rust_log_mentions_audit_target(spec) {
                filter
            } else {
                filter.add_directive(
                    DEFAULT_AUDIT_DIRECTIVE
                        .parse()
                        .expect("static audit directive must be valid"),
                )
            }
        }
        Err(_) => tracing_subscriber::EnvFilter::new(DEFAULT_LOG_FILTER),
    }
}

fn read_env_str_preserve_ctrl(name: &str) -> Result<Option<String>, String> {
    match std::env::var(name) {
        Ok(raw) => {
            if raw.bytes().any(|b| b.is_ascii_control()) {
                Ok(Some(raw))
            } else {
                let trimmed = raw.trim();
                if trimmed.is_empty() {
                    Ok(None)
                } else {
                    Ok(Some(trimmed.to_string()))
                }
            }
        }
        Err(std::env::VarError::NotPresent) => Ok(None),
        Err(std::env::VarError::NotUnicode(_)) => {
            Err(format!("environment variable {name} is not valid UTF-8"))
        }
    }
}

fn cli_postgres_url_has_embedded_password<I, S>(argv: I) -> bool
where
    I: IntoIterator<Item = S>,
    S: AsRef<std::ffi::OsStr>,
{
    let mut iter = argv.into_iter().skip(1);
    while let Some(arg) = iter.next() {
        let s = arg.as_ref().to_string_lossy();
        if s == "--" {
            break;
        }
        if let Some(val) = s.strip_prefix("--postgres-url=") {
            if postgres_url_has_password(val) {
                return true;
            }
        } else if s == "--postgres-url"
            && let Some(next) = iter.next()
        {
            let val = next.as_ref().to_string_lossy();
            if postgres_url_has_password(&val) {
                return true;
            }
        }
    }
    false
}

fn clean_opt_preserve_ctrl(opt: Option<String>) -> Option<String> {
    opt.and_then(|raw| {
        if raw.bytes().any(|b| b.is_ascii_control()) {
            Some(raw)
        } else {
            let trimmed = raw.trim();
            if trimmed.is_empty() {
                None
            } else {
                Some(trimmed.to_string())
            }
        }
    })
}

fn require_non_blank_path(
    opt: Option<PathBuf>,
    flag: &str,
    env_var: &str,
) -> Result<Option<PathBuf>, String> {
    match opt {
        None => Ok(None),
        Some(path) => {
            if path.as_os_str().is_empty() || path.to_str().is_some_and(|s| s.trim().is_empty()) {
                Err(format!(
                    "{flag} (or {env_var}) must not be empty or whitespace; unset it to disable"
                ))
            } else {
                Ok(Some(path))
            }
        }
    }
}

fn resolve_postgres_url_and_max_conns(
    postgres_url_arg: Option<String>,
    database_url_env: Option<String>,
    postgres_max_conns: usize,
) -> Result<String, String> {
    let url = clean_opt_preserve_ctrl(postgres_url_arg)
        .or_else(|| clean_opt_preserve_ctrl(database_url_env))
        .ok_or(
            "--postgres-url (or POSTGRES_URL / DATABASE_URL) is required when \
             --store-type=postgres",
        )?;
    if postgres_max_conns == 0 {
        return Err("--postgres-max-conns must be greater than 0".to_string());
    }
    Ok(url)
}

async fn run_migrate_only(args: &mut Args) -> Result<(), Box<dyn std::error::Error>> {
    let default_data_dir = default_server_data_dir();
    match args.store_type {
        StoreType::Memory => {
            return Err(
                "--migrate-only requires a persistent --store-type (sqlite, postgres, or spanner); \
                 refusing no-op migration on memory store"
                    .into(),
            );
        }
        StoreType::Sqlite => {
            let path = args
                .sqlite_path
                .clone()
                .unwrap_or_else(|| default_data_dir.join("jj_server.db"));
            if path == Path::new(":memory:") {
                return Err(
                    "--migrate-only requires a file-backed SQLite database; refusing no-op \
                     migration on ':memory:'"
                        .into(),
                );
            }
            info!(
                "--migrate-only: applying SQLite schema at {}",
                path.display()
            );
            let _ = SqliteMetadataStore::open(&path)?;
            info!("SQLite schema migrations applied");
        }
        StoreType::Postgres => {
            let ca_cert = require_non_blank_path(
                args.postgres_ca_cert.take(),
                "--postgres-ca-cert",
                "POSTGRES_CA_CERT",
            )?;
            let url = resolve_postgres_url_and_max_conns(
                args.postgres_url.take(),
                std::env::var("DATABASE_URL").ok(),
                args.postgres_max_conns,
            )?;
            info!("--migrate-only: applying PostgreSQL schema migrations");
            let cfg = PostgresConnectConfig {
                url,
                max_conns: 1,
                auto_migrate: true,
                ca_cert,
                tx_retries: None,
            };
            let _ = PostgresMetadataStore::connect(&cfg).await?;
            info!("PostgreSQL schema migrations applied");
        }
        StoreType::Spanner => {
            let database = args.spanner_database.clone().ok_or(
                "--spanner-database (or SPANNER_DATABASE) is required when --store-type=spanner",
            )?;
            let emulator_host_env = std::env::var("SPANNER_EMULATOR_HOST").ok();
            let emulator_rest_host_env = std::env::var("SPANNER_EMULATOR_REST_HOST").ok();
            let mut cfg = build_spanner_connect_config(
                args,
                database.clone(),
                emulator_host_env.as_deref(),
                emulator_rest_host_env.as_deref(),
            )?;
            cfg.auto_migrate = true;
            info!("--migrate-only: applying Cloud Spanner schema migrations for '{database}'");
            let _ = SpannerMetadataStore::connect(&cfg).await?;
            info!("Cloud Spanner schema migrations applied");
        }
    }
    Ok(())
}

#[tokio::main]
async fn main() {
    if let Err(e) = run().await {
        eprintln!("Error: {e}");
        std::process::exit(1);
    }
}

async fn run() -> Result<(), Box<dyn std::error::Error>> {
    let rust_log = std::env::var(tracing_subscriber::EnvFilter::DEFAULT_ENV).ok();
    tracing_subscriber::registry()
        .with(tracing_subscriber::fmt::layer())
        .with(build_env_filter(rust_log.as_deref()))
        .init();

    let mut args = Args::parse();
    let commit_token_secret = ScrubOnDrop(args.commit_token_secret.take());
    if cli_postgres_url_has_embedded_password(std::env::args_os()) {
        warn!(
            "--postgres-url was supplied on the command line with an embedded password, which is \
             visible to local users via process listings (ps / /proc); set the POSTGRES_URL or \
             DATABASE_URL environment variable instead"
        );
    }
    args.sqlite_path = args
        .sqlite_path
        .filter(|p| !p.as_os_str().is_empty() && p.to_str().is_none_or(|s| !s.trim().is_empty()));
    args.spanner_database = args
        .spanner_database
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());
    if args.migrate_only {
        return run_migrate_only(&mut args).await;
    }
    args.blob_path = args
        .blob_path
        .filter(|p| !p.as_os_str().is_empty() && p.to_str().is_none_or(|s| !s.trim().is_empty()));
    args.spill_dir = args
        .spill_dir
        .filter(|p| !p.as_os_str().is_empty() && p.to_str().is_none_or(|s| !s.trim().is_empty()));
    if let Some(ref spill_dir) = args.spill_dir {
        prepare_spill_dir(spill_dir)?;
    }
    args.blob_location_id = args
        .blob_location_id
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());
    let metrics_listen_addr: Option<std::net::SocketAddr> = args
        .metrics_listen
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|raw| {
            raw.parse::<std::net::SocketAddr>().map_err(|e| {
                format!(
                    "invalid --metrics-listen address '{raw}' \
                     (expected ip:port, e.g. 127.0.0.1:9090): {e}"
                )
            })
        })
        .transpose()?;
    let reconcile_kill_switch = build_reconcile_kill_switch(&args)?;
    if !reconcile_kill_switch.is_empty() {
        let (bypass_count, quarantine_count) = reconcile_kill_switch.counts();
        warn!(
            bypass_count,
            quarantine_count,
            bypass_repos = ?reconcile_kill_switch.bypass_repos(),
            quarantine_repos = ?reconcile_kill_switch.quarantine_repos(),
            "Per-repository op-head reconciliation kill switch enabled"
        );
    }
    let mut combined_tokens = std::mem::take(&mut args.auth_tokens);
    if let Some(token_file) = &args.auth_token_file {
        match load_tokens_from_file(token_file) {
            Ok(file_tokens) => combined_tokens.extend(file_tokens),
            Err(err) => {
                scrub_tokens(&mut combined_tokens);
                return Err(err.into());
            }
        }
    }
    let has_combined_tokens = !combined_tokens.is_empty();
    let auth_res = BearerAuthInterceptor::try_from_tokens(&combined_tokens);
    scrub_tokens(&mut combined_tokens);
    drop(combined_tokens);
    let auth = auth_res?;

    // A secret that renders as "" or " , " must not leave the server open without a trace.
    let cli_auth_flag = std::env::args_os().any(|a| {
        let s = a.to_string_lossy();
        s == "--auth-token" || s.starts_with("--auth-token=")
    });
    let auth_requested = has_combined_tokens
        || cli_auth_flag
        || args.auth_token_file.is_some()
        || std::env::var_os("JJ_SERVER_AUTH_TOKEN").is_some();
    if auth_requested && !auth.is_enabled() {
        return Err(
            "--auth-token (or JJ_SERVER_AUTH_TOKEN) is set but contains no non-empty \
                    token; unset it to run without authentication"
                .into(),
        );
    }

    let require_non_blank_str = |opt: Option<String>,
                                 flag: &str,
                                 env_var: &str|
     -> Result<Option<String>, String> {
        match opt {
            None => Ok(None),
            Some(raw) => {
                let trimmed = raw.trim();
                if trimmed.is_empty() {
                    Err(format!(
                        "{flag} (or {env_var}) must not be empty or whitespace; unset it to disable"
                    ))
                } else {
                    Ok(Some(trimmed.to_string()))
                }
            }
        }
    };

    let oidc_issuer = require_non_blank_str(
        args.auth_oidc_issuer.take(),
        "--auth-oidc-issuer",
        "JJ_SERVER_AUTH_OIDC_ISSUER",
    )?;
    let oidc_audience = require_non_blank_str(
        args.auth_oidc_audience.take(),
        "--auth-oidc-audience",
        "JJ_SERVER_AUTH_OIDC_AUDIENCE",
    )?;
    let oidc_jwks_uri = require_non_blank_str(
        args.auth_oidc_jwks_uri.take(),
        "--auth-oidc-jwks-uri",
        "JJ_SERVER_AUTH_OIDC_JWKS_URI",
    )?;
    let oidc_ca_cert = require_non_blank_path(
        args.auth_oidc_ca_cert.take(),
        "--auth-oidc-ca-cert",
        "JJ_SERVER_AUTH_OIDC_CA_CERT",
    )?;
    let oidc_config = match oidc_issuer {
        Some(issuer) => {
            let audience = oidc_audience.ok_or(
                "--auth-oidc-audience (or JJ_SERVER_AUTH_OIDC_AUDIENCE) is required when \
                 --auth-oidc-issuer is set",
            )?;
            Some(OidcAuthConfig {
                issuer,
                audience,
                jwks_uri: oidc_jwks_uri,
                ca_cert: oidc_ca_cert,
                enforce_actor_repo_suffix: args.auth_enforce_actor_repo_suffix,
            })
        }
        None => {
            if oidc_audience.is_some()
                || oidc_jwks_uri.is_some()
                || oidc_ca_cert.is_some()
                || args.auth_enforce_actor_repo_suffix
            {
                return Err(
                    "--auth-oidc-issuer (or JJ_SERVER_AUTH_OIDC_ISSUER) is required when OIDC auth \
                     options are configured"
                        .into(),
                );
            }
            None
        }
    };

    let k8s_url = require_non_blank_str(
        args.auth_k8s_tokenreview_url.take(),
        "--auth-k8s-tokenreview-url",
        "JJ_SERVER_AUTH_K8S_TOKENREVIEW_URL",
    )?;
    let k8s_aud = require_non_blank_str(
        args.auth_k8s_tokenreview_aud.take(),
        "--auth-k8s-tokenreview-aud",
        "JJ_SERVER_AUTH_K8S_TOKENREVIEW_AUD",
    )?;
    let k8s_ca_cert = require_non_blank_path(
        args.auth_k8s_ca_cert.take(),
        "--auth-k8s-ca-cert",
        "JJ_SERVER_AUTH_K8S_CA_CERT",
    )?;
    let k8s_sa_token_file = require_non_blank_path(
        args.auth_k8s_sa_token_file.take(),
        "--auth-k8s-sa-token-file",
        "JJ_SERVER_AUTH_K8S_SA_TOKEN_FILE",
    )?;
    let k8s_allowed_service_accounts =
        parse_k8s_allowed_service_accounts(args.auth_k8s_allowed_service_accounts.take())?;
    let k8s_config = match k8s_url {
        Some(url) => {
            let audience = k8s_aud.ok_or(
                "--auth-k8s-tokenreview-aud (or JJ_SERVER_AUTH_K8S_TOKENREVIEW_AUD) is required when \
                 --auth-k8s-tokenreview-url is set",
            )?;
            Some(K8sTokenReviewConfig {
                url,
                audience,
                ca_cert: k8s_ca_cert,
                sa_token_file: k8s_sa_token_file,
                allowed_service_accounts: k8s_allowed_service_accounts,
            })
        }
        None => {
            if k8s_aud.is_some()
                || k8s_ca_cert.is_some()
                || k8s_sa_token_file.is_some()
                || !k8s_allowed_service_accounts.is_empty()
            {
                return Err(
                    "--auth-k8s-tokenreview-url (or JJ_SERVER_AUTH_K8S_TOKENREVIEW_URL) is required \
                     when Kubernetes TokenReview options are configured"
                        .into(),
                );
            }
            None
        }
    };

    let commit_tokens = Arc::new(build_commit_token_authority(
        commit_token_secret,
        args.commit_token_secret_file.take(),
        args.commit_token_ttl_secs,
    )?);
    let commit_tokens_enabled = commit_tokens.is_configured();
    let project_access_policy =
        resolve_project_access_policy(args.project_sa_allowlist.take(), k8s_config.is_some())?
            .map(Arc::new);
    if commit_tokens_enabled {
        info!(
            "Commit-scoped read-only tokens enabled (default TTL: {}s)",
            commit_tokens.default_ttl_secs()
        );
    }
    if project_access_policy.is_some() {
        info!("Per-project Kubernetes ServiceAccount allowlist enabled");
    }

    let static_auth_enabled = auth.is_enabled();
    let oidc_enabled = oidc_config.is_some();
    let k8s_enabled = k8s_config.is_some();
    let auth_layer = ServerAuthLayer::new_with_commit_tokens(
        ServerAuthConfig {
            static_tokens: auth,
            oidc: oidc_config,
            k8s_tokenreview: k8s_config,
        },
        commit_tokens,
    )?;
    let enforce_actor_repo_suffix = auth_layer.enforce_actor_repo_suffix();

    let strict_auth_enabled = auth_layer.is_enabled();
    let listen_addrs = resolve_listen_addrs(
        &args.host,
        args.port,
        strict_auth_enabled,
        args.allow_unauthenticated,
    )
    .await?;
    enforce_metrics_listen_auth_policy(
        metrics_listen_addr,
        strict_auth_enabled,
        args.allow_unauthenticated,
    )?;
    if auth_layer.is_enabled() {
        let mut modes = Vec::new();
        if static_auth_enabled {
            modes.push("static-bearer");
        }
        if oidc_enabled {
            modes.push("oidc-jwt");
        }
        if k8s_enabled {
            modes.push("k8s-tokenreview");
        }
        if commit_tokens_enabled {
            modes.push("commit-token");
        }
        info!(
            "gRPC authentication enabled (modes: {}, enforce_actor_repo_suffix={})",
            modes.join(", "),
            enforce_actor_repo_suffix
        );
    } else {
        warn!("gRPC authentication disabled: gRPC services accept any caller");
    }

    let default_data_dir = default_server_data_dir();

    let resolved_sqlite_path = args
        .sqlite_path
        .clone()
        .unwrap_or_else(|| default_data_dir.join("jj_server.db"));
    let postgres_ca_cert = require_non_blank_path(
        args.postgres_ca_cert.take(),
        "--postgres-ca-cert",
        "POSTGRES_CA_CERT",
    )?;
    let gcs_bucket = clean_opt_preserve_ctrl(args.gcs_bucket.clone());
    let s3_bucket = clean_opt_preserve_ctrl(args.s3_bucket.take());
    let s3_endpoint = clean_opt_preserve_ctrl(args.s3_endpoint.take());
    let s3_location_id = clean_opt_preserve_ctrl(args.s3_location_id.take());
    let s3_region = clean_opt_preserve_ctrl(args.s3_region.take())
        .or_else(|| clean_opt_preserve_ctrl(std::env::var("AWS_REGION").ok()))
        .or_else(|| clean_opt_preserve_ctrl(std::env::var("AWS_DEFAULT_REGION").ok()))
        .unwrap_or_else(|| DEFAULT_S3_REGION.to_string());
    let has_gcs_bucket = gcs_bucket.is_some();
    let has_s3_bucket = s3_bucket.is_some();
    let has_blob_path = args.blob_path.is_some();

    let spanner_database = if args.store_type == StoreType::Spanner {
        let database = args.spanner_database.clone().ok_or(
            "--spanner-database (or SPANNER_DATABASE) is required when --store-type=spanner",
        )?;
        // Durable metadata over a silent in-memory blob default would lose file contents
        // on restart while commits and trees still reference them.
        if args.blob_store.is_none() && !has_gcs_bucket && !has_s3_bucket && !has_blob_path {
            return Err("--store-type=spanner requires an explicit blob store: set \
                        --gcs-bucket (GCS_BUCKET), --s3-bucket (S3_BUCKET), or --blob-path \
                        (BLOB_PATH), or pass --blob-store=memory (BLOB_STORE=memory) for \
                        throwaway tests"
                .into());
        }
        Some(database)
    } else {
        None
    };

    let postgres_config_url = if args.store_type == StoreType::Postgres {
        let url = resolve_postgres_url_and_max_conns(
            args.postgres_url.take(),
            std::env::var("DATABASE_URL").ok(),
            args.postgres_max_conns,
        )?;
        if args.blob_store.is_none() && !has_gcs_bucket && !has_s3_bucket && !has_blob_path {
            return Err(
                "--store-type=postgres requires an explicit blob store: set \
                        --s3-bucket (S3_BUCKET), --gcs-bucket (GCS_BUCKET), or --blob-path \
                        (BLOB_PATH), or pass --blob-store=memory (BLOB_STORE=memory) for \
                        throwaway tests"
                    .into(),
            );
        }
        Some(url)
    } else {
        None
    };

    let cache_capacity_bytes =
        resolve_blob_cache_capacity_bytes(args.blob_cache_mb, args.blob_cache_bytes)?;
    let storage_emulator_env = std::env::var("STORAGE_EMULATOR_HOST")
        .ok()
        .filter(|s| !s.trim().is_empty());

    let resolved_blob_store = resolve_blob_store(
        args.store_type,
        &resolved_sqlite_path,
        args.blob_store,
        has_gcs_bucket,
        has_s3_bucket,
        args.blob_path.as_deref(),
        &default_data_dir,
    )?;
    let has_local_peer_blob_dirs = args
        .local_peer_blob_dirs
        .iter()
        .any(|s| !s.trim().is_empty());
    validate_cloud_run_storage(
        std::env::var_os("K_SERVICE").as_deref(),
        args.store_type,
        &resolved_blob_store,
        has_local_peer_blob_dirs,
    )?;
    let mut primary_gcs_config = if matches!(resolved_blob_store, ResolvedBlobStore::Gcs) {
        let bucket =
            gcs_bucket.ok_or("--gcs-bucket (or GCS_BUCKET) is required when --blob-store=gcs")?;
        let (_, location_uri) = normalize_bucket_identifiers(&bucket)?;
        let cfg = GcsConnectConfig {
            bucket,
            endpoint: args.gcs_endpoint.clone(),
            emulator: is_storage_emulator_env_endpoint(
                args.gcs_endpoint.as_deref(),
                storage_emulator_env.as_deref(),
            ),
            disable_read_retries: false,
        };
        cfg.validate()?;
        Some((cfg, location_uri))
    } else {
        if let Some(bucket) = &gcs_bucket {
            normalize_bucket_identifiers(bucket)?;
        }
        if let Some(ep) = args.gcs_endpoint.as_deref()
            && (ep.bytes().any(|b| b.is_ascii_control()) || !ep.trim().is_empty())
        {
            validate_gcs_endpoint(
                ep,
                is_storage_emulator_env_endpoint(Some(ep), storage_emulator_env.as_deref()),
            )?;
        }
        None
    };

    let has_s3_peers = args
        .s3_peer_buckets
        .iter()
        .any(|s| s.bytes().any(|b| b.is_ascii_control()) || !s.trim().is_empty());
    let uses_s3 = matches!(resolved_blob_store, ResolvedBlobStore::S3) || has_s3_peers;

    let (mut primary_s3_config, s3_peer_configs) = if uses_s3 {
        // Fall back to ambient `AWS_*` credentials only as a complete unit when no explicit
        // `--s3-access-key` / `S3_*` credential input is set, so explicit S3 keys never mix with
        // an ambient `AWS_SESSION_TOKEN` or `AWS_SECRET_ACCESS_KEY`. Secret keys and session
        // tokens are read exclusively from environment variables (never CLI flags) to avoid
        // process-argv leaks, and are deferred until S3 primary or peer buckets are configured so
        // non-S3 servers ignore ambient `AWS_*` env vars.
        let explicit_s3_ak = clean_opt_preserve_ctrl(args.s3_access_key.take());
        let explicit_s3_sk = read_env_str_preserve_ctrl("S3_SECRET_ACCESS_KEY")?;
        let explicit_s3_st = read_env_str_preserve_ctrl("S3_SESSION_TOKEN")?;
        let (s3_access_key, s3_secret_key, s3_session_token) =
            if explicit_s3_ak.is_some() || explicit_s3_sk.is_some() || explicit_s3_st.is_some() {
                (explicit_s3_ak, explicit_s3_sk, explicit_s3_st)
            } else {
                (
                    read_env_str_preserve_ctrl("AWS_ACCESS_KEY_ID")?,
                    read_env_str_preserve_ctrl("AWS_SECRET_ACCESS_KEY")?,
                    read_env_str_preserve_ctrl("AWS_SESSION_TOKEN")?,
                )
            };
        let s3_defaults = S3ConnectConfig {
            bucket: String::new(),
            endpoint: s3_endpoint.clone(),
            location_id: None,
            region: s3_region,
            access_key: s3_access_key,
            secret_key: s3_secret_key,
            session_token: s3_session_token,
            path_style: args.s3_path_style,
            auto_create_bucket: args.s3_auto_create_bucket,
            disable_read_retries: false,
        };

        let primary = if matches!(resolved_blob_store, ResolvedBlobStore::S3) {
            let bucket =
                s3_bucket.ok_or("--s3-bucket (or S3_BUCKET) is required when --blob-store=s3")?;
            let cfg = S3ConnectConfig {
                bucket,
                location_id: s3_location_id,
                ..s3_defaults.clone()
            };
            let location_uri = cfg.resolved_location_uri()?;
            Some((cfg, location_uri))
        } else {
            if let Some(bucket) = &s3_bucket {
                normalize_s3_bucket(bucket)?;
            }
            if let Some(ep) = &s3_endpoint {
                validate_s3_endpoint(ep)?;
            }
            if let Some(loc_id) = &s3_location_id {
                validate_s3_location_id(loc_id)?;
            }
            None
        };

        let peers = parse_s3_peer_configs(&args.s3_peer_buckets, &s3_defaults)?;
        (primary, peers)
    } else {
        if let Some(bucket) = &s3_bucket {
            normalize_s3_bucket(bucket)?;
        }
        if let Some(ep) = &s3_endpoint {
            validate_s3_endpoint(ep)?;
        }
        if let Some(loc_id) = &s3_location_id {
            validate_s3_location_id(loc_id)?;
        }
        (None, Vec::new())
    };

    let mut gcs_peer_configs: Vec<(GcsConnectConfig, String)> = Vec::new();
    for raw_spec in &args.gcs_peer_buckets {
        let spec = if raw_spec.bytes().any(|b| b.is_ascii_control()) {
            raw_spec.as_str()
        } else {
            let trimmed = raw_spec.trim();
            if trimmed.is_empty() {
                continue;
            }
            trimmed
        };
        let (bucket, endpoint) = match spec.split_once('=') {
            Some((b, ep)) => {
                let bucket = if b.bytes().any(|c| c.is_ascii_control()) {
                    b
                } else {
                    b.trim()
                };
                let ep_clean = if ep.bytes().any(|c| c.is_ascii_control()) {
                    ep
                } else {
                    ep.trim()
                };
                if bucket.is_empty() || ep_clean.is_empty() {
                    return Err(format!(
                        "invalid --gcs-peer-buckets entry {spec:?} \
                         (expected <bucket> or <bucket>=<endpoint>)"
                    )
                    .into());
                }
                (bucket.to_string(), Some(ep_clean.to_string()))
            }
            None => (spec.to_string(), args.gcs_endpoint.clone()),
        };
        let (_, location_uri) = normalize_bucket_identifiers(&bucket)?;
        let emulator =
            is_storage_emulator_env_endpoint(endpoint.as_deref(), storage_emulator_env.as_deref());
        // Peer Cloud Storage stores are always wrapped under ReplicatedBlobStore, which owns
        // initial read failover and visibility retries, while idempotent fan-out uploads and
        // mid-stream download resume keep SDK retry/resume policies active.
        let cfg = GcsConnectConfig {
            bucket,
            endpoint,
            emulator,
            disable_read_retries: true,
        };
        cfg.validate()?;
        gcs_peer_configs.push((cfg, location_uri));
    }

    let mut local_peer_specs: Vec<(String, String)> = Vec::new();
    for spec in args
        .local_peer_blob_dirs
        .iter()
        .map(|s| s.trim())
        .filter(|s| !s.is_empty())
    {
        let (loc_uri, dir_str) = spec.split_once('=').ok_or_else(|| {
            format!("invalid --local-peer-blob-dirs entry '{spec}' (expected <uri>=<path>)")
        })?;
        let loc_uri = loc_uri.trim();
        let dir_str = dir_str.trim();
        if loc_uri.is_empty() || dir_str.is_empty() {
            return Err(format!(
                "invalid --local-peer-blob-dirs entry '{spec}' (expected <uri>=<path>)"
            )
            .into());
        }
        local_peer_specs.push((loc_uri.to_string(), dir_str.to_string()));
    }

    // Disable initial read retries on Cloud Storage or S3 only when ReplicatedBlobStore will own
    // peer failover or visibility retries. Primary upload retries (and Cloud Storage mid-stream
    // download resume) always stay enabled; single-bucket cache-only wrapping performs zero
    // retries, so initial read retries stay enabled on the inner client as the sole retry owner.
    if let Some((cfg, location_uri)) = primary_gcs_config.as_mut() {
        let has_distinct_peer = gcs_peer_configs.iter().any(|(_, loc)| loc != location_uri)
            || s3_peer_configs.iter().any(|(_, loc)| loc != location_uri)
            || local_peer_specs.iter().any(|(loc, _)| loc != location_uri);
        cfg.disable_read_retries =
            should_disable_primary_read_retries(has_distinct_peer, args.gcs_replication_retry_ms);
    }
    if let Some((cfg, location_uri)) = primary_s3_config.as_mut() {
        configure_primary_s3_retries(
            cfg,
            location_uri,
            &gcs_peer_configs,
            &s3_peer_configs,
            &local_peer_specs,
            args.gcs_replication_retry_ms,
        );
    }

    let metrics = ServerMetrics::new();
    metrics.attach_reconcile_kill_switch(reconcile_kill_switch.clone());

    let metadata_store: Arc<dyn MetadataStore> = match args.store_type {
        StoreType::Memory => Arc::new(MemoryMetadataStore::new()),
        StoreType::Sqlite => {
            info!(
                "Opening SQLite metadata store at {}",
                resolved_sqlite_path.display()
            );
            Arc::new(SqliteMetadataStore::open(&resolved_sqlite_path)?)
        }
        StoreType::Postgres => {
            let url = postgres_config_url.ok_or(
                "--postgres-url (or POSTGRES_URL / DATABASE_URL) is required when \
                 --store-type=postgres",
            )?;
            info!(
                "Connecting to PostgreSQL metadata store (max_conns={}, auto_migrate={})",
                args.postgres_max_conns, args.postgres_auto_migrate
            );
            let cfg = PostgresConnectConfig {
                url,
                max_conns: args.postgres_max_conns,
                auto_migrate: args.postgres_auto_migrate,
                ca_cert: postgres_ca_cert,
                tx_retries: Some(metrics.db_tx_retries_counter()),
            };
            Arc::new(PostgresMetadataStore::connect(&cfg).await?)
        }
        StoreType::Spanner => {
            let database = spanner_database.ok_or(
                "--spanner-database (or SPANNER_DATABASE) is required when --store-type=spanner",
            )?;
            let emulator_host_env = std::env::var("SPANNER_EMULATOR_HOST").ok();
            let emulator_rest_host_env = std::env::var("SPANNER_EMULATOR_REST_HOST").ok();
            let cfg = build_spanner_connect_config(
                &args,
                database.clone(),
                emulator_host_env.as_deref(),
                emulator_rest_host_env.as_deref(),
            )?;
            info!("Connecting to Cloud Spanner database '{database}'");
            Arc::new(
                SpannerMetadataStore::connect(&cfg)
                    .await?
                    .with_tx_retries_counter(metrics.db_tx_retries_counter()),
            )
        }
    };
    if matches!(resolved_blob_store, ResolvedBlobStore::Memory)
        && args.store_type != StoreType::Memory
    {
        warn!("Blob payloads are kept in memory and are lost on restart");
    }
    if let Some(warning) = local_blob_with_shared_metadata_warning(
        args.store_type,
        &resolved_blob_store,
        !local_peer_specs.is_empty(),
    ) {
        warn!("{warning}");
    }

    let primary_blob_store: Arc<dyn BlobStore> = match resolved_blob_store {
        ResolvedBlobStore::Memory => match &args.blob_location_id {
            Some(loc) => Arc::new(MemoryBlobStore::with_location(loc.clone())),
            None => Arc::new(MemoryBlobStore::new()),
        },
        ResolvedBlobStore::Local(blob_root) => {
            info!(
                "Opening local filesystem blob store at {}",
                blob_root.display()
            );
            match &args.blob_location_id {
                Some(loc) => Arc::new(LocalFsBlobStore::open_with_location_id(&blob_root, loc)?),
                None => Arc::new(LocalFsBlobStore::open(&blob_root)?),
            }
        }
        ResolvedBlobStore::S3 => {
            let (cfg, location_uri) = primary_s3_config
                .ok_or("--s3-bucket (or S3_BUCKET) is required when --blob-store=s3")?;
            info!(
                "Connecting to S3-compatible bucket '{location_uri}' (region={})",
                cfg.region
            );
            let s3 = S3BlobStore::connect(&cfg).await?;
            if !s3.auto_create_bucket() {
                s3.verify_bucket_access().await?;
            }
            Arc::new(s3)
        }
        ResolvedBlobStore::Gcs => {
            let (cfg, location_uri) = primary_gcs_config
                .ok_or("--gcs-bucket (or GCS_BUCKET) is required when --blob-store=gcs")?;
            info!("Connecting to Cloud Storage bucket '{location_uri}'");
            Arc::new(GcsBlobStore::connect(&cfg).await?)
        }
    };

    let mut seen_peer_locations: HashSet<String> = HashSet::new();
    seen_peer_locations.insert(primary_blob_store.location_id().to_string());
    let mut peer_stores: Vec<Arc<dyn BlobStore>> = Vec::new();
    for (cfg, location_uri) in select_unique_peers(
        gcs_peer_configs,
        &mut seen_peer_locations,
        "Cloud Storage bucket",
    ) {
        info!("Registering peer Cloud Storage bucket '{location_uri}'");
        peer_stores.push(Arc::new(GcsBlobStore::connect(&cfg).await?));
    }
    for (cfg, location_uri) in select_unique_peers(
        s3_peer_configs,
        &mut seen_peer_locations,
        "S3-compatible bucket",
    ) {
        info!(
            "Registering peer S3-compatible bucket '{location_uri}' (region={})",
            cfg.region
        );
        let peer = Arc::new(S3BlobStore::connect(&cfg).await?);
        if !peer.auto_create_bucket() {
            let probe_peer = Arc::clone(&peer);
            let probe_location = location_uri.clone();
            tokio::spawn(async move {
                const PEER_VERIFY_TIMEOUT: Duration = Duration::from_secs(5);
                match tokio::time::timeout(
                    PEER_VERIFY_TIMEOUT,
                    probe_peer.verify_bucket_access_once(),
                )
                .await
                {
                    Ok(Ok(())) => {}
                    Ok(Err(err)) => {
                        warn!(
                            location_id = %probe_location,
                            error = %err,
                            "Peer S3 bucket startup access check failed; continuing without \
                             blocking primary availability"
                        );
                    }
                    Err(_) => {
                        warn!(
                            location_id = %probe_location,
                            timeout_secs = PEER_VERIFY_TIMEOUT.as_secs(),
                            "Peer S3 bucket startup access check timed out; continuing without \
                             blocking primary availability"
                        );
                    }
                }
            });
        }
        peer_stores.push(peer);
    }
    for (dir_str, loc_uri) in select_unique_peers(
        local_peer_specs
            .into_iter()
            .map(|(loc, dir)| (dir, loc))
            .collect(),
        &mut seen_peer_locations,
        "local blob directory",
    ) {
        info!("Registering peer local blob directory '{loc_uri}' -> '{dir_str}'");
        peer_stores.push(Arc::new(LocalFsBlobStore::open_with_location_id(
            dir_str, loc_uri,
        )?));
    }

    let stream_spill_budget_bytes = args.stream_spill_budget_mb * 1024 * 1024;

    // The replication layer serves multi-bucket deployments; a single blob store reads directly
    // (including native ranged reads) unless an opt-in cache or retry window is requested.
    // Cross-request blob caching stays disabled (`0` bytes) by default even with peers.
    let blob_store: Arc<dyn BlobStore> =
        if !peer_stores.is_empty() || cache_capacity_bytes > 0 || args.gcs_replication_retry_ms > 0
        {
            let replicated = ReplicatedBlobStore::new(
                primary_blob_store,
                peer_stores,
                metadata_store.clone(),
                ReplicatedBlobStoreConfig {
                    cache_capacity_bytes,
                    replication_retry_budget: Duration::from_millis(args.gcs_replication_retry_ms),
                    initial_retry_backoff: Duration::from_millis(20),
                    async_write_fanout: args.gcs_async_write_fanout,
                    integrity_verifier: Some(Arc::new(verify_git_blob_sha1)),
                    spill_dir: args.spill_dir.clone(),
                    spill_budget_bytes: stream_spill_budget_bytes,
                },
            );
            metrics.attach_replication_stats(replicated.stats().clone());
            Arc::new(replicated)
        } else {
            primary_blob_store
        };

    // `parse_stream_memory_budget_mb` keeps this within the semaphore's permit range.
    let stream_memory_budget_bytes = (args.stream_memory_budget_mb * 1024 * 1024) as usize;
    let store = Arc::new(
        CompositeStore::with_config(
            metadata_store,
            blob_store,
            CompositeStoreConfig {
                inline_blob_threshold: args.inline_blob_threshold_bytes,
                validate_dependencies: true,
                registered_projects_cache_capacity: args.server_project_cache_entries,
            },
        )
        .with_stream_memory_budget(stream_memory_budget_bytes),
    );

    let (mut health_reporter, health_service) = tonic_health::server::health_reporter();
    health_reporter
        .set_service_status("", tonic_health::ServingStatus::Serving)
        .await;
    health_reporter
        .set_serving::<BackendServiceServer<JjServerBackendService>>()
        .await;
    health_reporter
        .set_serving::<OpStoreServiceServer<JjServerOpStoreService>>()
        .await;
    health_reporter
        .set_serving::<WorkspaceServiceServer<JjServerWorkspaceService>>()
        .await;
    health_reporter
        .set_serving::<WorkspacesServer<JjServerWorkspacesService>>()
        .await;
    health_reporter
        .set_serving::<AdminServer<JjServerAdminService>>()
        .await;

    let listener = tokio::net::TcpListener::bind(listen_addrs.as_slice()).await?;
    let local_addr = listener.local_addr()?;

    let max_file_bytes = args.max_file_mb * 1024 * 1024;
    // The blob store may cap files lower than the flag (the in-memory store at 256 MiB).
    let effective_max_file_bytes = store
        .max_blob_size_bytes()
        .map_or(max_file_bytes, |cap| cap.min(max_file_bytes));
    let authorizer = AuthorizedStoreFactory::new(store)
        .with_actor_repo_suffix_enforcement(enforce_actor_repo_suffix)
        .with_project_access_policy(project_access_policy);
    let mut backend_service =
        JjServerBackendService::with_authorized_store(authorizer.clone(), metrics.clone())
            .with_stream_spill_budget_bytes(stream_spill_budget_bytes)
            .with_max_file_bytes(max_file_bytes)
            .with_reconcile_kill_switch(reconcile_kill_switch.clone());
    info!(
        "File write limits: stream memory budget {} MiB, max file {} bytes",
        args.stream_memory_budget_mb, effective_max_file_bytes
    );
    if let Some(spill_dir) = args.spill_dir {
        info!(
            "Using upload spill directory {} (budget: {} MiB)",
            spill_dir.display(),
            args.stream_spill_budget_mb
        );
        backend_service = backend_service.with_spill_dir(spill_dir);
    }
    let op_store_service =
        JjServerOpStoreService::with_authorized_store(authorizer.clone(), metrics.clone())
            .with_reconcile_kill_switch(reconcile_kill_switch.clone());
    let workspace_service =
        JjServerWorkspaceService::with_authorized_store(authorizer.clone(), metrics.clone());
    let grpc_max_message_bytes = args.grpc_max_message_bytes;
    let workspaces_config = WorkspacesConfig {
        index_dir: args.workspaces_index_dir.clone(),
        kill_switch: reconcile_kill_switch,
        max_message_bytes: grpc_max_message_bytes,
        repo_cache_entries: args.workspaces_repo_cache_entries,
    };
    let workspaces_service =
        JjServerWorkspacesService::new(authorizer, metrics.clone(), workspaces_config);
    backend_service =
        backend_service.with_workspace_repo_cleanup(workspaces_service.repo_cleanup());
    let admin_service = workspaces_service.admin_service();

    let default_rpc_timeout = (args.default_rpc_timeout_secs > 0)
        .then(|| Duration::from_secs(args.default_rpc_timeout_secs));
    let default_stream_rpc_timeout = (args.default_stream_rpc_timeout_secs > 0)
        .then(|| Duration::from_secs(args.default_stream_rpc_timeout_secs));

    // Cap Admin control-plane RPC payloads at 4 MiB while still honoring tighter --grpc-max-message-bytes.
    let admin_max_message_bytes = grpc_max_message_bytes.min(4 * 1024 * 1024);

    let (shutdown_tx, mut grpc_shutdown_rx) = tokio::sync::watch::channel(false);
    let (bound_metrics_addr, metrics_task) = if let Some(metrics_addr) = metrics_listen_addr {
        let mut metrics_shutdown_rx = grpc_shutdown_rx.clone();
        // Also serve authenticated `jj_server.v1.Admin` gRPC on the metrics/admin listener so
        // callers targeting the admin port share the HTTP/1.1 + h2c listener with `/healthz`,
        // `/statz`, `/perfz`, and `/metrics`. `Http2GrpcOnlyLayer` rejects HTTP/1.1, non-POST,
        // and non-gRPC requests before auth, metrics, or handler dispatch.
        let admin_grpc = tower::ServiceBuilder::new()
            .map_response(|res: http::Response<_>| res.map(axum::body::Body::new))
            .layer(Http2GrpcOnlyLayer)
            .layer(
                ResilienceLayer::new(metrics.clone())
                    .with_default_timeouts(default_rpc_timeout, default_stream_rpc_timeout),
            )
            .layer(MetricsLayer::new(metrics.clone()))
            .layer(auth_layer.clone())
            .service(
                AdminServer::new(admin_service.clone())
                    .max_decoding_message_size(admin_max_message_bytes)
                    .max_encoding_message_size(admin_max_message_bytes),
            );
        let admin_router =
            axum::Router::new().route_service("/jj_server.v1.Admin/*rest", admin_grpc);
        let (bound, handle) = bind_and_serve_metrics_with_router(
            metrics_addr,
            metrics.clone(),
            Some(admin_router),
            async move {
                let _ = metrics_shutdown_rx.wait_for(|&stopped| stopped).await;
            },
        )
        .await?;
        (Some(bound), Some(handle))
    } else {
        (None, None)
    };

    tokio::spawn(async move {
        shutdown_signal().await;
        let _ = shutdown_tx.send(true);
    });

    if let Some(bound) = bound_metrics_addr {
        if !bound.ip().is_loopback() {
            let admin_auth_status = if strict_auth_enabled {
                "jj_server.v1.Admin gRPC requires authentication"
            } else {
                "jj_server.v1.Admin gRPC is UNAUTHENTICATED (--allow-unauthenticated)"
            };
            warn!(
                "Observability/admin server (--metrics-listen) bound to non-loopback address {}; \
                 observability endpoints /healthz, /statz, /perfz, and /metrics are unauthenticated (read-only); \
                 {}",
                bound, admin_auth_status
            );
        }
        info!("jj-server metrics server bound to {}", bound);
    }
    info!("jj-server listening on {}", local_addr);

    // `Server::builder().tcp_nodelay(true)` is ignored by `serve_with_incoming_shutdown`,
    // so enable TCP_NODELAY directly on every accepted socket to avoid 40ms delayed-ACK
    // stalls on short-lived CLI connections.
    let incoming = tokio_stream::StreamExt::map(
        tokio_stream::wrappers::TcpListenerStream::new(listener),
        |res| {
            res.inspect(|stream| {
                let _ = stream.set_nodelay(true);
            })
        },
    );
    // Layer ordering (outermost -> innermost):
    // 1. `ResilienceLayer`: catches panics across metrics, auth, and handlers, attaches
    //    `x-request-id` correlation spans/headers, enforces server default and client
    //    `grpc-timeout` deadlines via `RPC_DEADLINE` (leaving `Server::builder().timeout(...)`
    //    unset so Tonic's outer `GrpcTimeout` never races server defaults with `CANCELLED`),
    //    fails fast on already-expired deadlines before auth/DB work, and sanitizes every
    //    outgoing `grpc-message` header.
    // 2. `MetricsLayer`: measures authenticated RPC latency while ignoring health probes and
    //    `UNAUTHENTICATED` rejections returned by `ServerAuthLayer`.
    // 3. `ServerAuthLayer`: validates credentials and injects `CallerIdentity` before services.
    Server::builder()
        .tcp_nodelay(true)
        .http2_max_header_list_size(GRPC_HTTP2_MAX_HEADER_LIST_SIZE)
        .layer(
            ResilienceLayer::new(metrics.clone())
                .with_default_timeouts(default_rpc_timeout, default_stream_rpc_timeout),
        )
        .layer(MetricsLayer::new(metrics))
        .layer(auth_layer)
        .add_service(health_service)
        .add_service(
            BackendServiceServer::new(backend_service)
                .max_decoding_message_size(grpc_max_message_bytes)
                .max_encoding_message_size(grpc_max_message_bytes),
        )
        .add_service(
            OpStoreServiceServer::new(op_store_service)
                .max_decoding_message_size(grpc_max_message_bytes)
                .max_encoding_message_size(grpc_max_message_bytes),
        )
        .add_service(
            WorkspaceServiceServer::new(workspace_service)
                .max_decoding_message_size(grpc_max_message_bytes)
                .max_encoding_message_size(grpc_max_message_bytes),
        )
        .add_service(
            WorkspacesServer::new(workspaces_service)
                .max_decoding_message_size(grpc_max_message_bytes)
                .max_encoding_message_size(grpc_max_message_bytes),
        )
        .add_service(
            AdminServer::new(admin_service)
                .max_decoding_message_size(admin_max_message_bytes)
                .max_encoding_message_size(admin_max_message_bytes),
        )
        .serve_with_incoming_shutdown(incoming, async move {
            let _ = grpc_shutdown_rx.wait_for(|&stopped| stopped).await;
        })
        .await?;

    if let Some(mut handle) = metrics_task
        && tokio::time::timeout(Duration::from_secs(5), &mut handle)
            .await
            .is_err()
    {
        warn!(
            "Observability HTTP server did not shut down within 5s; aborting remaining connections"
        );
        handle.abort();
    }

    Ok(())
}

fn parse_s3_peer_configs(
    raw_specs: &[String],
    defaults: &S3ConnectConfig,
) -> Result<Vec<(S3ConnectConfig, String)>, String> {
    let mut out = Vec::new();
    for raw_spec in raw_specs {
        if !raw_spec.bytes().any(|b| b.is_ascii_control()) && raw_spec.trim().is_empty() {
            continue;
        }
        let mut cfg = parse_s3_peer_spec(raw_spec, defaults).map_err(|e| {
            let safe_spec = redact_s3_peer_spec(raw_spec);
            format!("invalid --s3-peer-buckets entry '{safe_spec}': {e}")
        })?;
        // Peer S3 stores are always wrapped under ReplicatedBlobStore, which owns initial read
        // failover and visibility retries while idempotent fan-out uploads keep inner HTTP retries
        // active.
        cfg.disable_read_retries = true;
        let location_uri = cfg.resolved_location_uri().map_err(|e| {
            let safe_spec = redact_s3_peer_spec(raw_spec);
            format!("invalid --s3-peer-buckets entry '{safe_spec}': {e}")
        })?;
        out.push((cfg, location_uri));
    }
    Ok(out)
}

/// Disables inner S3 read/head HTTP retries on the primary bucket only when `ReplicatedBlobStore`
/// owns failover (at least one distinct peer) or visibility-lag retries
/// (`replication_retry_ms > 0`). Idempotent upload retries always stay active; enabling only the
/// opt-in blob cache (`--blob-cache-mb` / `--blob-cache-bytes`) on a single bucket wraps the store
/// in `ReplicatedBlobStore` for caching only, so inner S3 read retries stay enabled.
fn configure_primary_s3_retries(
    cfg: &mut S3ConnectConfig,
    primary_location_uri: &str,
    gcs_peer_configs: &[(GcsConnectConfig, String)],
    s3_peer_configs: &[(S3ConnectConfig, String)],
    local_peer_specs: &[(String, String)],
    replication_retry_ms: u64,
) {
    let has_distinct_peer = gcs_peer_configs
        .iter()
        .any(|(_, loc)| loc != primary_location_uri)
        || s3_peer_configs
            .iter()
            .any(|(_, loc)| loc != primary_location_uri)
        || local_peer_specs
            .iter()
            .any(|(loc, _)| loc != primary_location_uri);
    cfg.disable_read_retries =
        should_disable_primary_read_retries(has_distinct_peer, replication_retry_ms);
}

fn select_unique_peers<T>(
    peers: Vec<(T, String)>,
    seen_peer_locations: &mut HashSet<String>,
    kind: &str,
) -> Vec<(T, String)> {
    let mut selected = Vec::with_capacity(peers.len());
    for (cfg, location_uri) in peers {
        if !seen_peer_locations.insert(location_uri.clone()) {
            info!("Skipping local or duplicate peer {kind} '{location_uri}'");
            continue;
        }
        selected.push((cfg, location_uri));
    }
    selected
}

/// Resolves on SIGINT (Ctrl-C) or SIGTERM. `docker stop`, Kubernetes, and systemd send SIGTERM.
async fn shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let mut sigterm = match signal(SignalKind::terminate()) {
            Ok(s) => s,
            Err(e) => {
                warn!("Failed to install SIGTERM handler: {e}; only SIGINT will stop the server");
                wait_for_ctrl_c().await;
                return;
            }
        };
        tokio::select! {
            () = wait_for_ctrl_c() => {}
            _ = sigterm.recv() => info!("SIGTERM received, shutting down..."),
        }
    }
    #[cfg(not(unix))]
    wait_for_ctrl_c().await;
}

async fn wait_for_ctrl_c() {
    match tokio::signal::ctrl_c().await {
        Ok(()) => info!("SIGINT received, shutting down..."),
        Err(e) => warn!("Failed to listen for SIGINT: {e}, shutting down..."),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_cli_spanner_emulator_flag_defaults_false_and_parses_true() {
        let default_args = Args::try_parse_from(["jj-server"]).unwrap();
        assert!(!default_args.spanner_emulator);
        assert_eq!(default_args.server_project_cache_entries, 0);

        let emu_args = Args::try_parse_from([
            "jj-server",
            "--store-type=spanner",
            "--spanner-database=projects/p/instances/i/databases/d",
            "--spanner-endpoint=127.0.0.1:9010",
            "--spanner-emulator",
            "--spanner-auto-migrate",
            "--blob-store=memory",
            "--server-project-cache-entries=2048",
        ])
        .unwrap();
        assert!(emu_args.spanner_emulator);
        assert!(emu_args.spanner_auto_migrate);
        assert_eq!(emu_args.spanner_endpoint.as_deref(), Some("127.0.0.1:9010"));
        assert_eq!(emu_args.server_project_cache_entries, 2048);

        // `SPANNER_EMULATOR_HOST` is plumbed explicitly into `SpannerConnectConfig` at the CLI
        // boundary when Omni/TLS is not enabled, and ignored when `--spanner-omni` is set.
        let env_cfg = build_spanner_connect_config(
            &default_args,
            "projects/p/instances/i/databases/d".to_string(),
            Some("127.0.0.1:9010"),
            Some("127.0.0.1:9020"),
        )
        .unwrap();
        assert!(env_cfg.emulator);
        assert_eq!(env_cfg.endpoint.as_deref(), Some("127.0.0.1:9010"));
        assert_eq!(env_cfg.admin_endpoint.as_deref(), Some("127.0.0.1:9020"));

        let emu_cfg = build_spanner_connect_config(
            &emu_args,
            "projects/p/instances/i/databases/d".to_string(),
            None,
            None,
        )
        .unwrap();
        assert!(emu_cfg.emulator);
        assert!(emu_cfg.auto_migrate);
        assert_eq!(emu_cfg.endpoint.as_deref(), Some("127.0.0.1:9010"));
        assert_eq!(emu_cfg.admin_endpoint, None);

        // Managed Cloud Spanner without emulator flags or endpoints remains valid.
        let prod_cfg = build_spanner_connect_config(
            &default_args,
            "projects/p/instances/i/databases/d".to_string(),
            None,
            None,
        )
        .unwrap();
        assert!(!prod_cfg.emulator);
        assert_eq!(prod_cfg.endpoint, None);
        assert_eq!(prod_cfg.admin_endpoint, None);

        let omni_args = Args::try_parse_from([
            "jj-server",
            "--spanner-omni",
            "--spanner-endpoint=omni.internal:443",
        ])
        .unwrap();
        let omni_cfg = build_spanner_connect_config(
            &omni_args,
            "projects/p/instances/i/databases/d".to_string(),
            Some("127.0.0.1:9010"),
            Some("127.0.0.1:9020"),
        )
        .unwrap();
        assert!(!omni_cfg.emulator);
        assert_eq!(omni_cfg.endpoint.as_deref(), Some("omni.internal:443"));
        assert_eq!(omni_cfg.admin_endpoint, None);
    }

    #[test]
    fn test_cli_spanner_emulator_rejects_missing_endpoint_and_gates_rest_env() {
        use clap::CommandFactory;

        // `SPANNER_EMULATOR_REST_HOST` must not be bound directly via clap `env` on
        // `--spanner-admin-endpoint`, or it would bypass the `!tls_or_omni` guard.
        let cmd = Args::command();
        let admin_arg = cmd
            .get_arguments()
            .find(|a| a.get_id() == "spanner_admin_endpoint")
            .expect("spanner_admin_endpoint argument must exist");
        assert_eq!(
            admin_arg.get_env(),
            None,
            "--spanner-admin-endpoint must not bind SPANNER_EMULATOR_REST_HOST directly in clap"
        );

        let db = "projects/p/instances/i/databases/d".to_string();

        // `--spanner-emulator` without any data endpoint must fail fast instead of falling
        // open to production Cloud Spanner.
        let no_ep_args = Args::try_parse_from(["jj-server", "--spanner-emulator"]).unwrap();
        let err = build_spanner_connect_config(&no_ep_args, db.clone(), None, None).unwrap_err();
        assert!(
            err.contains("--spanner-endpoint") && err.contains("SPANNER_EMULATOR_HOST"),
            "unexpected error: {err}"
        );

        // Same when `--spanner-auto-migrate` is enabled and endpoint is blank whitespace.
        let blank_ep_args = Args::try_parse_from([
            "jj-server",
            "--spanner-emulator",
            "--spanner-auto-migrate",
            "--spanner-endpoint=   ",
        ])
        .unwrap();
        let err = build_spanner_connect_config(
            &blank_ep_args,
            db.clone(),
            Some("  "),
            Some("127.0.0.1:9020"),
        )
        .unwrap_err();
        assert!(err.contains("data endpoint"), "unexpected error: {err}");

        // Setting only `SPANNER_EMULATOR_REST_HOST` enables emulator mode but still lacks a
        // data endpoint, so it must be rejected too.
        let default_args = Args::try_parse_from(["jj-server"]).unwrap();
        let err =
            build_spanner_connect_config(&default_args, db.clone(), None, Some("127.0.0.1:9020"))
                .unwrap_err();
        assert!(err.contains("data endpoint"), "unexpected error: {err}");

        // TLS-only Omni config also ignores `SPANNER_EMULATOR_REST_HOST`.
        let tls_args = Args::try_parse_from([
            "jj-server",
            "--spanner-omni-ca-cert=/tmp/ca.pem",
            "--spanner-endpoint=omni.internal:443",
        ])
        .unwrap();
        let tls_cfg = build_spanner_connect_config(
            &tls_args,
            db,
            Some("127.0.0.1:9010"),
            Some("127.0.0.1:9020"),
        )
        .unwrap();
        assert!(!tls_cfg.emulator);
        assert_eq!(tls_cfg.endpoint.as_deref(), Some("omni.internal:443"));
        assert_eq!(tls_cfg.admin_endpoint, None);
    }

    #[test]
    fn test_cli_inline_blob_threshold_bytes_enforces_4mib_upper_bound() {
        let max_arg = format!("--inline-blob-threshold-bytes={MAX_INLINE_BLOB_THRESHOLD_BYTES}");
        let at_max = Args::try_parse_from(["jj-server", &max_arg]).unwrap();
        assert_eq!(
            at_max.inline_blob_threshold_bytes,
            MAX_INLINE_BLOB_THRESHOLD_BYTES
        );

        let over_arg = format!(
            "--inline-blob-threshold-bytes={}",
            MAX_INLINE_BLOB_THRESHOLD_BYTES + 1
        );
        let err = Args::try_parse_from(["jj-server", &over_arg])
            .err()
            .expect("value above 4 MiB must be rejected");
        assert!(
            err.to_string().contains("exceeds maximum allowed value"),
            "unexpected error: {err}"
        );
    }
    #[test]
    fn test_cli_blob_cache_mb_defaults_to_zero_and_validates_overrides() {
        let default_args = Args::try_parse_from(["jj-server"]).unwrap();
        assert_eq!(default_args.blob_cache_mb, 0);
        assert_eq!(default_args.blob_cache_bytes, None);
        assert_eq!(
            resolve_blob_cache_capacity_bytes(
                default_args.blob_cache_mb,
                default_args.blob_cache_bytes
            )
            .unwrap(),
            0
        );

        let opt_in_mb = Args::try_parse_from(["jj-server", "--blob-cache-mb=64"]).unwrap();
        assert_eq!(opt_in_mb.blob_cache_mb, 64);
        assert_eq!(
            resolve_blob_cache_capacity_bytes(opt_in_mb.blob_cache_mb, opt_in_mb.blob_cache_bytes)
                .unwrap(),
            64 * 1024 * 1024
        );

        let opt_in_bytes = Args::try_parse_from(["jj-server", "--blob-cache-bytes=4096"]).unwrap();
        assert_eq!(
            resolve_blob_cache_capacity_bytes(
                opt_in_bytes.blob_cache_mb,
                opt_in_bytes.blob_cache_bytes
            )
            .unwrap(),
            4096
        );

        let conflict = resolve_blob_cache_capacity_bytes(64, Some(4096)).unwrap_err();
        assert!(
            conflict.contains("--blob-cache-mb") && conflict.contains("--blob-cache-bytes"),
            "unexpected conflict error: {conflict}"
        );

        let overflow = resolve_blob_cache_capacity_bytes(usize::MAX, None).unwrap_err();
        assert!(
            overflow.contains("overflows"),
            "unexpected overflow error: {overflow}"
        );

        assert!(is_storage_emulator_env_endpoint(
            Some(" http://gcs-emulator:4443 "),
            Some("http://gcs-emulator:4443")
        ));
        assert!(!is_storage_emulator_env_endpoint(
            Some("http://remote.example:4443"),
            Some("http://gcs-emulator:4443")
        ));
        assert!(!is_storage_emulator_env_endpoint(
            Some("http://remote.example:4443"),
            None
        ));
    }

    #[test]
    fn test_resolve_blob_store_handles_sqlite_memory_without_literal_memory_blobs_dir() {
        let default_dir = Path::new("/var/lib/jj-server");
        let sqlite_mem = Path::new(":memory:");
        let sqlite_file = Path::new("/tmp/jj_server.db");
        let explicit_blobs = Path::new("/tmp/custom-blobs");

        // --store-type=sqlite --sqlite-path=:memory: defaults to in-memory blobs.
        assert_eq!(
            resolve_blob_store(
                StoreType::Sqlite,
                sqlite_mem,
                None,
                false,
                false,
                None,
                default_dir
            ),
            Ok(ResolvedBlobStore::Memory)
        );
        // Explicit --blob-store=local without --blob-path falls back to default data dir,
        // never `./:memory:.blobs`.
        assert_eq!(
            resolve_blob_store(
                StoreType::Sqlite,
                sqlite_mem,
                Some(BlobStoreType::Local),
                false,
                false,
                None,
                default_dir
            ),
            Ok(ResolvedBlobStore::Local(default_dir.join("blobs")))
        );
        // Explicit --blob-path uses Local with that exact path even for :memory: SQLite.
        assert_eq!(
            resolve_blob_store(
                StoreType::Sqlite,
                sqlite_mem,
                None,
                false,
                false,
                Some(explicit_blobs),
                default_dir
            ),
            Ok(ResolvedBlobStore::Local(explicit_blobs.to_path_buf()))
        );
        // File-backed SQLite still derives a sibling `<db>.blobs` directory by default.
        assert_eq!(
            resolve_blob_store(
                StoreType::Sqlite,
                sqlite_file,
                None,
                false,
                false,
                None,
                default_dir
            ),
            Ok(ResolvedBlobStore::Local(PathBuf::from(
                "/tmp/jj_server.db.blobs"
            )))
        );
        // Memory metadata defaults to Memory blobs; Spanner/Postgres select Gcs/S3 or explicit
        // Local, and setting both buckets without --blob-store fails closed.
        assert_eq!(
            resolve_blob_store(
                StoreType::Memory,
                sqlite_file,
                None,
                false,
                false,
                None,
                default_dir
            ),
            Ok(ResolvedBlobStore::Memory)
        );
        assert_eq!(
            resolve_blob_store(
                StoreType::Spanner,
                sqlite_file,
                Some(BlobStoreType::Local),
                false,
                false,
                None,
                default_dir
            ),
            Ok(ResolvedBlobStore::Local(default_dir.join("blobs")))
        );
        assert_eq!(
            resolve_blob_store(
                StoreType::Spanner,
                sqlite_file,
                None,
                true,
                false,
                None,
                default_dir
            ),
            Ok(ResolvedBlobStore::Gcs)
        );
        assert_eq!(
            resolve_blob_store(
                StoreType::Postgres,
                sqlite_file,
                None,
                false,
                true,
                None,
                default_dir
            ),
            Ok(ResolvedBlobStore::S3)
        );
        assert!(
            resolve_blob_store(
                StoreType::Postgres,
                sqlite_file,
                None,
                true,
                true,
                None,
                default_dir
            )
            .is_err()
        );
    }

    #[test]
    fn test_cloud_run_guard_and_shared_metadata_local_blob_warning() {
        use std::ffi::OsStr;

        let local_blobs = ResolvedBlobStore::Local(PathBuf::from("/data/blobs"));
        let k_svc = Some(OsStr::new("jj-server"));

        // On Cloud Run (`K_SERVICE` set), SQLite, in-memory storage, local blobs, and
        // LOCAL_PEER_BLOB_DIRS all fail closed.
        for (store, blobs, has_local_peers) in [
            (StoreType::Sqlite, &local_blobs, false),
            (StoreType::Sqlite, &ResolvedBlobStore::Memory, false),
            (StoreType::Sqlite, &ResolvedBlobStore::Gcs, false),
            (StoreType::Memory, &ResolvedBlobStore::Memory, false),
            (StoreType::Memory, &local_blobs, false),
            (StoreType::Memory, &ResolvedBlobStore::Gcs, false),
            (StoreType::Spanner, &local_blobs, false),
            (StoreType::Spanner, &ResolvedBlobStore::Memory, false),
            (StoreType::Spanner, &ResolvedBlobStore::Gcs, true),
            (StoreType::Postgres, &local_blobs, false),
            (StoreType::Postgres, &ResolvedBlobStore::Memory, false),
            (StoreType::Postgres, &ResolvedBlobStore::S3, true),
        ] {
            let err = validate_cloud_run_storage(k_svc, store, blobs, has_local_peers)
                .expect_err("Cloud Run must reject non-shared metadata, blobs, or local peers");
            assert!(
                err.contains("K_SERVICE")
                    && err.contains("STORE_TYPE=spanner")
                    && err.contains("STORE_TYPE=postgres")
                    && err.contains("GCS_BUCKET")
                    && err.contains("S3_BUCKET"),
                "unexpected Cloud Run error for ({store:?}, {blobs:?}, peers={has_local_peers}): {err}"
            );
        }

        // On Cloud Run, Spanner/Postgres + GCS/S3 without local peer dirs pass.
        for (store, blobs) in [
            (StoreType::Spanner, &ResolvedBlobStore::Gcs),
            (StoreType::Spanner, &ResolvedBlobStore::S3),
            (StoreType::Postgres, &ResolvedBlobStore::S3),
            (StoreType::Postgres, &ResolvedBlobStore::Gcs),
        ] {
            assert!(
                validate_cloud_run_storage(k_svc, store, blobs, false).is_ok(),
                "expected ({store:?}, {blobs:?}) to be allowed on Cloud Run"
            );
        }

        // Off Cloud Run (unset or blank `K_SERVICE`), SQLite, memory, and local blobs are allowed.
        for unset in [None, Some(OsStr::new("")), Some(OsStr::new("   "))] {
            assert!(
                validate_cloud_run_storage(unset, StoreType::Sqlite, &local_blobs, false).is_ok()
            );
            assert!(
                validate_cloud_run_storage(
                    unset,
                    StoreType::Memory,
                    &ResolvedBlobStore::Memory,
                    false
                )
                .is_ok()
            );
            assert!(
                validate_cloud_run_storage(unset, StoreType::Spanner, &local_blobs, true).is_ok()
            );
        }

        // Prominent warning fires when Spanner or Postgres is paired with Local blobs or
        // LOCAL_PEER_BLOB_DIRS.
        let spanner_warn =
            local_blob_with_shared_metadata_warning(StoreType::Spanner, &local_blobs, false)
                .expect("Spanner + Local blobs must emit warning");
        assert!(
            spanner_warn.contains("is paired with Cloud Spanner metadata")
                && spanner_warn.contains("single-replica")
                && spanner_warn.contains("persistent volume")
                && spanner_warn.contains("--gcs-bucket")
                && spanner_warn.contains("--s3-bucket"),
            "unexpected Spanner warning: {spanner_warn}"
        );
        let spanner_both_warn =
            local_blob_with_shared_metadata_warning(StoreType::Spanner, &local_blobs, true)
                .expect("Spanner + Local blobs + local peers must emit warning");
        assert!(
            spanner_both_warn.contains("are paired with Cloud Spanner metadata")
                && spanner_both_warn.contains("LOCAL_PEER_BLOB_DIRS"),
            "unexpected Spanner combined warning: {spanner_both_warn}"
        );
        let postgres_warn =
            local_blob_with_shared_metadata_warning(StoreType::Postgres, &local_blobs, false)
                .expect("Postgres + Local blobs must emit warning");
        assert!(
            postgres_warn.contains("is paired with PostgreSQL metadata")
                && postgres_warn.contains("PostgreSQL")
                && postgres_warn.contains("single-replica")
                && postgres_warn.contains("--gcs-bucket")
                && postgres_warn.contains("--s3-bucket"),
            "unexpected Postgres warning: {postgres_warn}"
        );
        let spanner_peer_warn = local_blob_with_shared_metadata_warning(
            StoreType::Spanner,
            &ResolvedBlobStore::Gcs,
            true,
        )
        .expect("Spanner + LOCAL_PEER_BLOB_DIRS must emit warning");
        assert!(
            spanner_peer_warn.contains("are paired with Cloud Spanner metadata")
                && spanner_peer_warn.contains("LOCAL_PEER_BLOB_DIRS")
                && spanner_peer_warn.contains("single-replica"),
            "unexpected Spanner local peer warning: {spanner_peer_warn}"
        );
        let postgres_peer_warn = local_blob_with_shared_metadata_warning(
            StoreType::Postgres,
            &ResolvedBlobStore::S3,
            true,
        )
        .expect("Postgres + LOCAL_PEER_BLOB_DIRS must emit warning");
        assert!(
            postgres_peer_warn.contains("LOCAL_PEER_BLOB_DIRS")
                && postgres_peer_warn.contains("PostgreSQL"),
            "unexpected Postgres local peer warning: {postgres_peer_warn}"
        );
        assert!(
            local_blob_with_shared_metadata_warning(StoreType::Sqlite, &local_blobs, true)
                .is_none()
        );
        assert!(
            local_blob_with_shared_metadata_warning(StoreType::Memory, &local_blobs, true)
                .is_none()
        );
        assert!(
            local_blob_with_shared_metadata_warning(
                StoreType::Spanner,
                &ResolvedBlobStore::Gcs,
                false
            )
            .is_none()
        );
        assert!(
            local_blob_with_shared_metadata_warning(
                StoreType::Postgres,
                &ResolvedBlobStore::S3,
                false
            )
            .is_none()
        );
    }

    #[test]
    fn test_s3_peer_configs_skip_primary_deduplicate_and_block_local_collisions() {
        let defaults = S3ConnectConfig {
            bucket: String::new(),
            endpoint: Some("http://127.0.0.1:9000".to_string()),
            location_id: None,
            region: "us-east-1".to_string(),
            access_key: None,
            secret_key: None,
            session_token: None,
            path_style: Some(true),
            auto_create_bucket: Some(false),
            disable_read_retries: false,
        };
        let primary_location = "s3://127.0.0.1:9000/my-bucket".to_string();

        // Symmetric deployment where `--s3-peer-buckets` lists only the primary bucket in
        // multiple equivalent forms (including normalized endpoint forms) must produce zero peers
        // (so ReplicatedBlobStore is not spuriously enabled).
        let primary_only_specs = vec![
            "my-bucket".to_string(),
            "s3://my-bucket".to_string(),
            "s3://my-bucket/".to_string(),
            "s3://my-bucket=http://127.0.0.1:9000/".to_string(),
            "my-bucket=http://127.1:9000".to_string(),
            "   ".to_string(),
        ];
        let parsed = parse_s3_peer_configs(&primary_only_specs, &defaults).unwrap();
        let mut seen = HashSet::from([primary_location.clone()]);
        let selected = select_unique_peers(parsed, &mut seen, "S3-compatible bucket");
        assert!(
            selected.is_empty(),
            "primary bucket in --s3-peer-buckets must be skipped"
        );

        // Two custom S3 endpoints sharing the same bucket name (`jj-blobs`) produce distinct
        // endpoint-qualified `location_uri`s and must BOTH be kept, while truly identical
        // `(endpoint, bucket)` duplicates are deduplicated and collisions with
        // `--local-peer-blob-dirs` are blocked.
        let shared_name_specs = vec![
            "s3://jj-blobs=http://127.0.0.1:9000".to_string(),
            "s3://jj-blobs:us-west-2=http://127.0.0.1:9001".to_string(),
            "jj-blobs:eu-west-1=http://127.0.0.1:9001/".to_string(),
            "jj-blobs:eu-central-1=http://127.0.0.1:9002".to_string(),
        ];
        let parsed_shared = parse_s3_peer_configs(&shared_name_specs, &defaults).unwrap();
        let mut seen_shared = HashSet::from(["s3://127.0.0.1:9000/jj-blobs".to_string()]);
        let selected_shared =
            select_unique_peers(parsed_shared, &mut seen_shared, "S3-compatible bucket");
        assert_eq!(selected_shared.len(), 2);
        assert_eq!(selected_shared[0].1, "s3://127.0.0.1:9001/jj-blobs");
        assert_eq!(selected_shared[0].0.region, "us-west-2");
        assert!(selected_shared[0].0.disable_read_retries);
        assert_eq!(selected_shared[1].1, "s3://127.0.0.1:9002/jj-blobs");
        assert_eq!(selected_shared[1].0.region, "eu-central-1");
        assert!(selected_shared[1].0.disable_read_retries);

        // Duplicate S3 peers on the same endpoint keep the first entry and record canonical
        // endpoint-qualified URIs in `seen_peer_locations`, blocking later collisions with
        // `--local-peer-blob-dirs`.
        let mixed_specs = vec![
            "s3://my-bucket".to_string(),
            "s3://peer-a:us-west-2=http://127.0.0.1:9001".to_string(),
            "peer-a:eu-west-1=http://127.0.0.1:9001/".to_string(),
            "peer-b".to_string(),
        ];
        let parsed = parse_s3_peer_configs(&mixed_specs, &defaults).unwrap();
        let mut seen = HashSet::from([primary_location]);
        let selected = select_unique_peers(parsed, &mut seen, "S3-compatible bucket");
        assert_eq!(selected.len(), 2);
        assert_eq!(selected[0].1, "s3://127.0.0.1:9001/peer-a");
        assert_eq!(selected[0].0.region, "us-west-2");
        assert_eq!(
            selected[0].0.endpoint.as_deref(),
            Some("http://127.0.0.1:9001")
        );
        assert!(selected[0].0.disable_read_retries);
        assert_eq!(selected[1].1, "s3://127.0.0.1:9000/peer-b");
        assert_eq!(selected[1].0.region, "us-east-1");
        assert!(selected[1].0.disable_read_retries);

        let local_peers = vec![
            (
                "/tmp/dup".to_string(),
                "s3://127.0.0.1:9001/peer-a".to_string(),
            ),
            ("/tmp/ok".to_string(), "s3://local-peer".to_string()),
        ];
        let selected_local = select_unique_peers(local_peers, &mut seen, "local blob directory");
        assert_eq!(
            selected_local,
            vec![("/tmp/ok".to_string(), "s3://local-peer".to_string())]
        );

        // Standard AWS S3 (no custom endpoint) uses globally unique `s3://<bucket>` URIs.
        let aws_defaults = S3ConnectConfig {
            bucket: String::new(),
            endpoint: None,
            region: "us-east-1".to_string(),
            ..Default::default()
        };
        let aws_parsed = parse_s3_peer_configs(
            &[
                "s3://aws-primary".to_string(),
                "s3://aws-peer:eu-west-1".to_string(),
                "aws-peer/".to_string(),
            ],
            &aws_defaults,
        )
        .unwrap();
        let mut aws_seen = HashSet::from(["s3://aws-primary".to_string()]);
        let aws_selected = select_unique_peers(aws_parsed, &mut aws_seen, "S3-compatible bucket");
        assert_eq!(aws_selected.len(), 1);
        assert_eq!(aws_selected[0].1, "s3://aws-peer");
        assert!(aws_selected[0].0.disable_read_retries);

        // Multi-site MinIO clusters that each reach their local MinIO at `http://minio:9000`
        // use `--s3-location-id` for the primary and `<location_id>=<bucket>[:<region>]=<endpoint>`
        // for symmetric peer lists: self-location entries are deduplicated and distinct sites stay.
        let site_args = Args::try_parse_from([
            "jj-server",
            "--s3-bucket=jj-blobs",
            "--s3-endpoint=http://minio:9000",
            "--s3-location-id=s3://site-a/jj-blobs",
            "--s3-peer-buckets=s3://site-a/jj-blobs=jj-blobs=https://minio-a.example.com,s3://site-b/jj-blobs=jj-blobs:eu-west-1=https://minio-b.example.com",
        ])
        .unwrap();
        assert_eq!(
            site_args.s3_location_id.as_deref(),
            Some("s3://site-a/jj-blobs")
        );
        let site_defaults = S3ConnectConfig {
            bucket: String::new(),
            endpoint: site_args.s3_endpoint.clone(),
            location_id: None,
            region: "us-east-1".to_string(),
            ..Default::default()
        };
        let site_primary_cfg = S3ConnectConfig {
            bucket: site_args.s3_bucket.clone().unwrap(),
            location_id: site_args.s3_location_id.clone(),
            ..site_defaults.clone()
        };
        let site_primary_loc = site_primary_cfg.resolved_location_uri().unwrap();
        assert_eq!(site_primary_loc, "s3://site-a/jj-blobs");
        let site_peers = parse_s3_peer_configs(&site_args.s3_peer_buckets, &site_defaults).unwrap();
        let mut site_seen = HashSet::from([site_primary_loc]);
        let site_selected = select_unique_peers(site_peers, &mut site_seen, "S3-compatible bucket");
        assert_eq!(site_selected.len(), 1);
        assert_eq!(site_selected[0].1, "s3://site-b/jj-blobs");
        assert_eq!(site_selected[0].0.bucket, "jj-blobs");
        assert_eq!(site_selected[0].0.region, "eu-west-1");
        assert_eq!(
            site_selected[0].0.endpoint.as_deref(),
            Some("https://minio-b.example.com")
        );
    }

    #[test]
    fn test_primary_s3_retries_stay_enabled_with_single_bucket_opt_in_blob_cache() {
        let args = Args::try_parse_from([
            "jj-server",
            "--store-type=postgres",
            "--postgres-url=postgres://localhost/jj",
            "--s3-bucket=s3://primary-bucket",
            "--blob-cache-mb=64",
        ])
        .unwrap();
        let cache_capacity_bytes =
            resolve_blob_cache_capacity_bytes(args.blob_cache_mb, args.blob_cache_bytes).unwrap();
        assert!(cache_capacity_bytes > 0);
        assert_eq!(args.gcs_replication_retry_ms, 0);

        let defaults = S3ConnectConfig {
            bucket: String::new(),
            endpoint: Some("http://127.0.0.1:9000".to_string()),
            location_id: None,
            region: "us-east-1".to_string(),
            access_key: None,
            secret_key: None,
            session_token: None,
            path_style: Some(true),
            auto_create_bucket: Some(false),
            disable_read_retries: false,
        };
        let mut primary_cfg = S3ConnectConfig {
            bucket: "s3://primary-bucket".to_string(),
            ..defaults.clone()
        };
        let primary_location = primary_cfg.resolved_location_uri().unwrap();
        assert_eq!(primary_location, "s3://127.0.0.1:9000/primary-bucket");

        // Single-bucket S3 + opt-in blob cache (`cache_capacity_bytes > 0`, no peers,
        // `gcs_replication_retry_ms == 0`) wraps S3 in ReplicatedBlobStore for caching only, so
        // inner S3 read retries must stay enabled.
        configure_primary_s3_retries(
            &mut primary_cfg,
            &primary_location,
            &[],
            &[],
            &[],
            args.gcs_replication_retry_ms,
        );
        assert!(
            !primary_cfg.disable_read_retries,
            "single-bucket S3 with opt-in cache and no peers/retry budget must keep inner read retries enabled"
        );

        // Symmetric `--s3-peer-buckets` or `--local-peer-blob-dirs` matching only the primary
        // location still has no distinct peer.
        let self_only_s3_peers = parse_s3_peer_configs(
            &[
                "primary-bucket".to_string(),
                "s3://primary-bucket/".to_string(),
            ],
            &defaults,
        )
        .unwrap();
        let self_only_local_peers = vec![(primary_location.clone(), "/tmp/primary".to_string())];
        configure_primary_s3_retries(
            &mut primary_cfg,
            &primary_location,
            &[],
            &self_only_s3_peers,
            &self_only_local_peers,
            0,
        );
        assert!(!primary_cfg.disable_read_retries);

        // A peer with the SAME bucket name on a DIFFERENT custom endpoint counts as a distinct
        // peer and disables primary read retries so ReplicatedBlobStore owns failover.
        let same_name_other_ep_peers = parse_s3_peer_configs(
            &["s3://primary-bucket=http://127.0.0.1:9001".to_string()],
            &defaults,
        )
        .unwrap();
        configure_primary_s3_retries(
            &mut primary_cfg,
            &primary_location,
            &[],
            &same_name_other_ep_peers,
            &[],
            0,
        );
        assert!(primary_cfg.disable_read_retries);

        // Enabling a replication retry budget disables inner S3 read retries so
        // ReplicatedBlobStore remains the sole read-retry owner.
        primary_cfg.disable_read_retries = false;
        configure_primary_s3_retries(&mut primary_cfg, &primary_location, &[], &[], &[], 250);
        assert!(primary_cfg.disable_read_retries);

        // Any distinct peer (S3, GCS, or local) disables inner S3 read retries so
        // ReplicatedBlobStore owns failover.
        primary_cfg.disable_read_retries = false;
        let distinct_s3_peers =
            parse_s3_peer_configs(&["s3://peer-bucket".to_string()], &defaults).unwrap();
        configure_primary_s3_retries(
            &mut primary_cfg,
            &primary_location,
            &[],
            &distinct_s3_peers,
            &[],
            0,
        );
        assert!(primary_cfg.disable_read_retries);

        primary_cfg.disable_read_retries = false;
        let distinct_gcs_peers = vec![(
            GcsConnectConfig {
                bucket: "gcs-peer".to_string(),
                endpoint: None,
                emulator: false,
                disable_read_retries: true,
            },
            "gs://gcs-peer".to_string(),
        )];
        configure_primary_s3_retries(
            &mut primary_cfg,
            &primary_location,
            &distinct_gcs_peers,
            &[],
            &[],
            0,
        );
        assert!(primary_cfg.disable_read_retries);

        primary_cfg.disable_read_retries = false;
        let distinct_local_peers = vec![("file:///tmp/peer".to_string(), "/tmp/peer".to_string())];
        configure_primary_s3_retries(
            &mut primary_cfg,
            &primary_location,
            &[],
            &[],
            &distinct_local_peers,
            0,
        );
        assert!(primary_cfg.disable_read_retries);
    }

    #[test]
    fn test_primary_read_retries_stay_enabled_for_single_bucket_cache_only() {
        // Single-bucket opt-in cache (`--blob-cache-mb` / `--blob-cache-bytes` with no peers and
        // default `--gcs-replication-retry-ms=0`) wraps in `ReplicatedBlobStore` with zero
        // replication retries, so initial read retries stay active on the inner client as the sole
        // retry owner.
        let cache_only_mb = Args::try_parse_from(["jj-server", "--blob-cache-mb=64"]).unwrap();
        assert_eq!(cache_only_mb.gcs_replication_retry_ms, 0);
        assert!(
            resolve_blob_cache_capacity_bytes(
                cache_only_mb.blob_cache_mb,
                cache_only_mb.blob_cache_bytes,
            )
            .unwrap()
                > 0
        );
        assert!(!should_disable_primary_read_retries(
            false,
            cache_only_mb.gcs_replication_retry_ms
        ));

        let cache_only_bytes =
            Args::try_parse_from(["jj-server", "--blob-cache-bytes=4096"]).unwrap();
        assert_eq!(cache_only_bytes.gcs_replication_retry_ms, 0);
        assert!(
            resolve_blob_cache_capacity_bytes(
                cache_only_bytes.blob_cache_mb,
                cache_only_bytes.blob_cache_bytes,
            )
            .unwrap()
                > 0
        );
        assert!(!should_disable_primary_read_retries(
            false,
            cache_only_bytes.gcs_replication_retry_ms
        ));

        assert!(!should_disable_primary_read_retries(false, 0));

        // Configuring a distinct peer or a non-zero replication retry budget transfers initial
        // read-retry ownership to `ReplicatedBlobStore`, disabling inner initial read retries
        // while keeping upload retries and mid-stream download resume active.
        assert!(should_disable_primary_read_retries(true, 0));
        assert!(should_disable_primary_read_retries(false, 250));
        assert!(should_disable_primary_read_retries(true, 250));
    }

    #[test]
    fn test_cli_stream_memory_budget_mb_defaults_and_validates() {
        let default_args = Args::try_parse_from(["jj-server"]).unwrap();
        assert_eq!(default_args.stream_memory_budget_mb, 256);

        let custom_args =
            Args::try_parse_from(["jj-server", "--stream-memory-budget-mb=64"]).unwrap();
        assert_eq!(custom_args.stream_memory_budget_mb, 64);

        let err = Args::try_parse_from(["jj-server", "--stream-memory-budget-mb=0"])
            .err()
            .expect("a zero memory budget must be rejected");
        assert!(
            err.to_string().contains("must be at least 1"),
            "unexpected error: {err}"
        );

        let overflow_arg = format!("--stream-memory-budget-mb={}", u64::MAX);
        let err = Args::try_parse_from(["jj-server", &overflow_arg])
            .err()
            .expect("a budget past the semaphore's permit range must be rejected");
        assert!(
            err.to_string()
                .contains("exceeds maximum supported memory budget"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn test_cli_max_file_mb_defaults_to_512_and_cannot_exceed_it() {
        let default_args = Args::try_parse_from(["jj-server"]).unwrap();
        assert_eq!(default_args.max_file_mb, 512);

        let lower_args = Args::try_parse_from(["jj-server", "--max-file-mb=64"]).unwrap();
        assert_eq!(lower_args.max_file_mb, 64);

        for bad in ["0", "513"] {
            let arg = format!("--max-file-mb={bad}");
            let err = Args::try_parse_from(["jj-server", &arg])
                .err()
                .unwrap_or_else(|| panic!("--max-file-mb={bad} must be rejected"));
            assert!(
                err.to_string().contains("must be between 1 and 512"),
                "unexpected error for {bad}: {err}"
            );
        }
    }

    #[test]
    fn test_cli_stream_spill_budget_and_spill_dir_flags_and_validation() {
        let default_args = Args::try_parse_from(["jj-server"]).unwrap();
        assert_eq!(
            default_args.stream_spill_budget_mb,
            DEFAULT_STREAM_SPILL_BUDGET_MB
        );
        assert_eq!(default_args.spill_dir, None);

        let custom_args = Args::try_parse_from([
            "jj-server",
            "--stream-spill-budget-mb=256",
            "--spill-dir=/var/tmp/jj-server-spills",
        ])
        .unwrap();
        assert_eq!(custom_args.stream_spill_budget_mb, 256);
        assert_eq!(
            custom_args.spill_dir,
            Some(PathBuf::from("/var/tmp/jj-server-spills"))
        );

        let zero_args = Args::try_parse_from(["jj-server", "--stream-spill-budget-mb=0"]).unwrap();
        assert_eq!(zero_args.stream_spill_budget_mb, 0);

        let overflow_arg = format!("--stream-spill-budget-mb={}", u64::MAX);
        let err = Args::try_parse_from(["jj-server", &overflow_arg])
            .err()
            .expect("overflowing spill budget must be rejected");
        assert!(
            err.to_string()
                .contains("exceeds maximum supported spill budget"),
            "unexpected error: {err}"
        );

        let temp = tempfile::tempdir().unwrap();
        let nested_spill_dir = temp.path().join("nested").join("spills");
        prepare_spill_dir(&nested_spill_dir).unwrap();
        assert!(nested_spill_dir.is_dir());
        assert_eq!(
            std::fs::read_dir(&nested_spill_dir).unwrap().count(),
            0,
            "startup writability probe must leave no stray files"
        );
        // Existing directory also passes validation.
        prepare_spill_dir(&nested_spill_dir).unwrap();

        let not_a_dir = temp.path().join("regular-file");
        std::fs::write(&not_a_dir, b"not a directory").unwrap();
        let file_err = prepare_spill_dir(&not_a_dir).unwrap_err();
        assert!(
            file_err.to_string().contains("not a directory"),
            "unexpected error: {file_err}"
        );
    }

    #[test]
    fn test_build_env_filter_defaults_and_honors_rust_log_overrides() {
        use std::sync::Mutex;

        #[derive(Clone, Default)]
        struct BufferWriter(Arc<Mutex<Vec<u8>>>);

        struct GuardWriter(Arc<Mutex<Vec<u8>>>);

        impl std::io::Write for GuardWriter {
            fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
                self.0.lock().unwrap().extend_from_slice(buf);
                Ok(buf.len())
            }

            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }

        impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for BufferWriter {
            type Writer = GuardWriter;

            fn make_writer(&'a self) -> Self::Writer {
                GuardWriter(Arc::clone(&self.0))
            }
        }

        let capture = |rust_log: Option<&str>| -> String {
            let buf = BufferWriter::default();
            let subscriber = tracing_subscriber::registry()
                .with(
                    tracing_subscriber::fmt::layer()
                        .with_ansi(false)
                        .with_target(true)
                        .with_writer(buf.clone()),
                )
                .with(build_env_filter(rust_log));
            tracing::subscriber::with_default(subscriber, || {
                tracing::debug!(target: "jj_server", "srv-debug");
                tracing::info!(target: "jj_server", "srv-info");
                tracing::debug!(target: "audit", "audit-debug");
                tracing::info!(target: "audit", "audit-info");
                tracing::warn!(target: "audit", "audit-warn");
                tracing::error!(target: "audit", "audit-error");
                tracing::error!(target: "jj_server", "srv-error");
            });
            String::from_utf8(buf.0.lock().unwrap().clone()).unwrap()
        };

        for unset in [None, Some(""), Some("   "), Some(", ,")] {
            let out = capture(unset);
            assert!(!out.contains("srv-debug"), "rust_log={unset:?}:\n{out}");
            assert!(out.contains("srv-info"), "rust_log={unset:?}:\n{out}");
            assert!(!out.contains("audit-debug"), "rust_log={unset:?}:\n{out}");
            assert!(out.contains("audit-info"), "rust_log={unset:?}:\n{out}");
            assert!(out.contains("audit-warn"), "rust_log={unset:?}:\n{out}");
            assert!(out.contains("srv-error"), "rust_log={unset:?}:\n{out}");
        }

        // Custom RUST_LOG without an explicit `audit` directive keeps `audit=info` enabled.
        for spec in [
            "jj_server=debug",
            "jj_server=debug,",
            ",jj_server=debug, ",
            "jj_server=debug,my_audit=off",
            "jj_server=debug,auditor=off",
            "jj_server=debug,audit::sub=off",
            "jj_server=debug,other[req{audit=\"off\"}]=debug",
        ] {
            let out = capture(Some(spec));
            assert!(out.contains("srv-debug"), "spec={spec}:\n{out}");
            assert!(out.contains("srv-info"), "spec={spec}:\n{out}");
            assert!(out.contains("audit-info"), "spec={spec}:\n{out}");
            assert!(out.contains("audit-warn"), "spec={spec}:\n{out}");
            assert!(!out.contains("audit-debug"), "spec={spec}:\n{out}");
        }

        // Global level overrides without an explicit `audit` directive still preserve `audit=info`.
        let error_out = capture(Some("error"));
        assert!(!error_out.contains("srv-debug"), "got:\n{error_out}");
        assert!(!error_out.contains("srv-info"), "got:\n{error_out}");
        assert!(error_out.contains("audit-info"), "got:\n{error_out}");
        assert!(error_out.contains("audit-warn"), "got:\n{error_out}");
        assert!(error_out.contains("srv-error"), "got:\n{error_out}");

        // Explicit `audit` directives take full control (including disabling or raising level).
        for off_spec in ["audit=off", "error,audit=off", "jj_server=debug,audit=off"] {
            let out = capture(Some(off_spec));
            assert!(!out.contains("audit-info"), "spec={off_spec}:\n{out}");
            assert!(!out.contains("audit-warn"), "spec={off_spec}:\n{out}");
            assert!(!out.contains("audit-error"), "spec={off_spec}:\n{out}");
        }
        let debug_audit_off = capture(Some("jj_server=debug,audit=off"));
        assert!(
            debug_audit_off.contains("srv-debug"),
            "got:\n{debug_audit_off}"
        );

        let audit_error_out = capture(Some("audit=error"));
        assert!(
            !audit_error_out.contains("audit-info"),
            "got:\n{audit_error_out}"
        );
        assert!(
            !audit_error_out.contains("audit-warn"),
            "got:\n{audit_error_out}"
        );
        assert!(
            audit_error_out.contains("audit-error"),
            "got:\n{audit_error_out}"
        );

        let bare_audit_out = capture(Some("audit"));
        assert!(
            bare_audit_out.contains("audit-debug"),
            "got:\n{bare_audit_out}"
        );
        assert!(
            bare_audit_out.contains("audit-info"),
            "got:\n{bare_audit_out}"
        );
        assert!(
            bare_audit_out.contains("audit-warn"),
            "got:\n{bare_audit_out}"
        );

        assert!(rust_log_mentions_audit_target("audit"));
        assert!(rust_log_mentions_audit_target("audit=off"));
        assert!(rust_log_mentions_audit_target(
            "jj_server=debug, audit[delete]=warn"
        ));
        assert!(!rust_log_mentions_audit_target(
            "my_audit=off,auditor=warn,audit::sub=off"
        ));
        assert!(!rust_log_mentions_audit_target(
            "foo[{a=\"1\",audit=\"2\"}]=debug"
        ));

        // Invalid RUST_LOG syntax falls back to the default filter (keeping audit enabled).
        let invalid_out = capture(Some("jj_server===bogus"));
        assert!(invalid_out.contains("srv-info"), "got:\n{invalid_out}");
        assert!(invalid_out.contains("audit-info"), "got:\n{invalid_out}");
        assert!(invalid_out.contains("audit-warn"), "got:\n{invalid_out}");
    }

    #[test]
    fn test_enforce_actor_repo_suffix_help_documents_non_actor_identities() {
        use clap::CommandFactory as _;

        let help = Args::command().render_long_help().to_string();
        let normalized = help.split_whitespace().collect::<Vec<_>>().join(" ");
        assert!(
            normalized.contains("--auth-enforce-actor-repo-suffix"),
            "missing flag in help:\n{help}"
        );
        assert!(
            normalized.contains("does not protect an actor's repository from other")
                && normalized.contains("ServiceAccount")
                && normalized.contains("static Bearer tokens"),
            "help text must document that non-actor identities can still modify/delete actor repos:\n{help}"
        );
    }
    #[test]
    fn test_s3_secret_and_session_token_flags_are_rejected_on_cli_argv() {
        use clap::CommandFactory as _;

        for forbidden_flag in ["--s3-secret-key=topsecret", "--s3-session-token=tok"] {
            let err = Args::try_parse_from(["jj-server", forbidden_flag])
                .err()
                .unwrap_or_else(|| panic!("{forbidden_flag} must be rejected by CLI parser"));
            assert_eq!(
                err.kind(),
                clap::error::ErrorKind::UnknownArgument,
                "expected UnknownArgument for {forbidden_flag}, got: {err}"
            );
        }

        let help = Args::command().render_long_help().to_string();
        assert!(
            !help.contains("--s3-secret-key") && !help.contains("--s3-session-token"),
            "--help must not advertise --s3-secret-key or --s3-session-token:\n{help}"
        );
        assert!(
            help.contains("S3_SECRET_ACCESS_KEY") && help.contains("S3_SESSION_TOKEN"),
            "--help should document S3_SECRET_ACCESS_KEY and S3_SESSION_TOKEN env vars:\n{help}"
        );
    }

    #[test]
    fn test_cli_postgres_url_embedded_password_detector() {
        assert!(cli_postgres_url_has_embedded_password([
            "jj-server",
            "--postgres-url=postgres://alice:secret@db.example.com:5432/jj",
        ]));
        assert!(cli_postgres_url_has_embedded_password([
            "jj-server",
            "--postgres-url",
            "postgresql://alice:secret@db.example.com/jj",
        ]));
        assert!(cli_postgres_url_has_embedded_password([
            "jj-server",
            "--postgres-url=postgres://alice@db.example.com/jj?password=secret",
        ]));
        assert!(cli_postgres_url_has_embedded_password([
            "jj-server",
            "--postgres-url",
            "host=db.example.com user=alice password=secret dbname=jj",
        ]));
        assert!(cli_postgres_url_has_embedded_password([
            "jj-server",
            "--postgres-url=host=db.example.com user=alice sslpassword=secret",
        ]));

        assert!(!cli_postgres_url_has_embedded_password([
            "jj-server",
            "--postgres-url=postgres://alice@db.example.com:5432/jj",
        ]));
        assert!(!cli_postgres_url_has_embedded_password([
            "jj-server",
            "--postgres-url",
            "host=localhost  port=5432  user=alice dbname=jj",
        ]));
        assert!(!cli_postgres_url_has_embedded_password([
            "jj-server",
            "--store-type=postgres",
        ]));
        assert!(!cli_postgres_url_has_embedded_password([
            "jj-server",
            "--",
            "--postgres-url=postgres://alice:secret@db.example.com/jj",
        ]));
    }

    #[test]
    fn test_cli_reconcile_kill_switch_flags_parse_and_validate() {
        use jj_server::reconcile_op_heads::ReconcileRepoMode;

        let default_args = Args::try_parse_from(["jj-server"]).unwrap();
        assert!(default_args.reconcile_bypass_repos.is_empty());
        assert!(default_args.reconcile_quarantine_repos.is_empty());
        assert!(
            build_reconcile_kill_switch(&default_args)
                .unwrap()
                .is_empty()
        );

        let args = Args::try_parse_from([
            "jj-server",
            "--reconcile-bypass-repos=repo-a, repo-b",
            "--reconcile-bypass-repos=repo-c",
            "--reconcile-quarantine-repos=repo-q1,repo-q2",
        ])
        .unwrap();
        let ks = build_reconcile_kill_switch(&args).unwrap();
        assert_eq!(ks.counts(), (3, 2));
        assert_eq!(ks.mode_for("repo-a"), ReconcileRepoMode::Bypass);
        assert_eq!(ks.mode_for("repo-b"), ReconcileRepoMode::Bypass);
        assert_eq!(ks.mode_for("repo-c"), ReconcileRepoMode::Bypass);
        assert_eq!(ks.mode_for("repo-q1"), ReconcileRepoMode::Quarantine);
        assert_eq!(ks.mode_for("repo-q2"), ReconcileRepoMode::Quarantine);
        assert_eq!(ks.mode_for("repo-normal"), ReconcileRepoMode::Normal);

        let conflict_args = Args::try_parse_from([
            "jj-server",
            "--reconcile-bypass-repos=repo-a,shared-repo",
            "--reconcile-quarantine-repos=shared-repo",
        ])
        .unwrap();
        let conflict_err = build_reconcile_kill_switch(&conflict_args)
            .expect_err("overlapping bypass and quarantine repos must be rejected");
        assert!(
            conflict_err.contains("cannot be configured in both"),
            "unexpected conflict error: {conflict_err}"
        );

        for bad in ["../bad", "repo\nnewline", "repo\ttab"] {
            let bad_args =
                Args::try_parse_from(["jj-server", &format!("--reconcile-quarantine-repos={bad}")])
                    .unwrap();
            assert!(
                build_reconcile_kill_switch(&bad_args).is_err(),
                "invalid repo_id {bad:?} must fail startup validation"
            );
        }

        // Verify `--help` documents Quarantine full-outage semantics and repo_id-keyed matching.
        use clap::CommandFactory as _;
        let help = Args::command().render_long_help().to_string();
        let normalized = help.split_whitespace().collect::<Vec<_>>().join(" ");
        assert!(
            normalized.contains("UpdateOpHeads")
                && normalized.contains("PublishOperation")
                && normalized.contains("full `jj` client outage")
                && normalized.contains("`jj log`")
                && normalized.contains("`jj st`")
                && normalized.contains("--reconcile-bypass-repos")
                && normalized.contains("match by `repo_id`")
                && normalized.contains("inherits the override until restart"),
            "CLI help must document Quarantine outage semantics and repo_id matching:\n{help}"
        );
    }

    #[test]
    fn test_cli_default_rpc_timeout_flags_defaults_overrides_and_zero_disable() {
        let default_args = Args::try_parse_from(["jj-server"]).unwrap();
        assert_eq!(default_args.default_rpc_timeout_secs, 60);
        assert_eq!(default_args.default_stream_rpc_timeout_secs, 600);

        let custom_args = Args::try_parse_from([
            "jj-server",
            "--default-rpc-timeout-secs=15",
            "--default-stream-rpc-timeout-secs=900",
        ])
        .unwrap();
        assert_eq!(custom_args.default_rpc_timeout_secs, 15);
        assert_eq!(custom_args.default_stream_rpc_timeout_secs, 900);

        let disabled_args = Args::try_parse_from([
            "jj-server",
            "--default-rpc-timeout-secs=0",
            "--default-stream-rpc-timeout-secs=0",
        ])
        .unwrap();
        assert_eq!(disabled_args.default_rpc_timeout_secs, 0);
        assert_eq!(disabled_args.default_stream_rpc_timeout_secs, 0);
    }

    #[test]
    fn test_cli_migrate_only_flag_and_postgres_validation_helper() {
        let default_args = Args::try_parse_from(["jj-server"]).unwrap();
        assert!(!default_args.migrate_only);

        let migrate_args = Args::try_parse_from(["jj-server", "--migrate-only"]).unwrap();
        assert!(migrate_args.migrate_only);

        assert_eq!(
            resolve_postgres_url_and_max_conns(
                None,
                Some("postgres://127.0.0.1:5432/jj".to_string()),
                16,
            )
            .unwrap(),
            "postgres://127.0.0.1:5432/jj"
        );
        assert!(
            resolve_postgres_url_and_max_conns(None, None, 16)
                .unwrap_err()
                .contains("--postgres-url")
        );
        assert!(
            resolve_postgres_url_and_max_conns(
                Some("postgres://127.0.0.1:5432/jj".to_string()),
                None,
                0,
            )
            .unwrap_err()
            .contains("--postgres-max-conns")
        );
    }

    #[test]
    fn test_cli_k8s_allowed_service_accounts_fail_closed_and_repeated_flags() {
        let default_args = Args::try_parse_from(["jj-server"]).unwrap();
        assert_eq!(default_args.auth_k8s_allowed_service_accounts, None);
        assert!(
            parse_k8s_allowed_service_accounts(default_args.auth_k8s_allowed_service_accounts)
                .unwrap()
                .is_empty()
        );

        let comma_args = Args::try_parse_from([
            "jj-server",
            "--auth-k8s-allowed-service-accounts=local/console, system:serviceaccount:local:seed",
        ])
        .unwrap();
        assert_eq!(
            parse_k8s_allowed_service_accounts(comma_args.auth_k8s_allowed_service_accounts)
                .unwrap(),
            vec![
                "local/console".to_string(),
                "system:serviceaccount:local:seed".to_string(),
            ]
        );

        let repeated_args = Args::try_parse_from([
            "jj-server",
            "--auth-k8s-allowed-service-accounts=local/console",
            "--auth-k8s-allowed-service-accounts=system:serviceaccount:local:seed,prod/worker",
        ])
        .unwrap();
        assert_eq!(
            parse_k8s_allowed_service_accounts(repeated_args.auth_k8s_allowed_service_accounts)
                .unwrap(),
            vec![
                "local/console".to_string(),
                "system:serviceaccount:local:seed".to_string(),
                "prod/worker".to_string(),
            ]
        );

        for bad in [
            "",
            "   ",
            ",",
            " , ",
            "local/console,",
            ",local/console",
            "local/console,,local/seed",
            "local/console, ,local/seed",
            "local/console\n",
            "local/console\r\n",
        ] {
            let arg = format!("--auth-k8s-allowed-service-accounts={bad}");
            let parsed = Args::try_parse_from(["jj-server", &arg]).unwrap();
            assert!(
                parse_k8s_allowed_service_accounts(parsed.auth_k8s_allowed_service_accounts)
                    .is_err(),
                "malformed allowlist {bad:?} must fail closed"
            );
        }
        assert!(parse_k8s_allowed_service_accounts(Some(Vec::new())).is_err());
    }

    #[test]
    fn test_validate_grpc_max_message_bytes() {
        assert_eq!(
            validate_grpc_max_message_bytes(jj_server_common::MAX_GRPC_MESSAGE_BYTES).unwrap(),
            jj_server_common::MAX_GRPC_MESSAGE_BYTES
        );
        assert_eq!(
            validate_grpc_max_message_bytes(MIN_GRPC_MAX_MESSAGE_BYTES).unwrap(),
            MIN_GRPC_MAX_MESSAGE_BYTES
        );
        assert_eq!(
            validate_grpc_max_message_bytes(MAX_GRPC_MAX_MESSAGE_BYTES).unwrap(),
            MAX_GRPC_MAX_MESSAGE_BYTES
        );
        assert!(validate_grpc_max_message_bytes(0).is_err());
        assert!(validate_grpc_max_message_bytes(MIN_GRPC_MAX_MESSAGE_BYTES - 1).is_err());
        assert!(validate_grpc_max_message_bytes(MAX_GRPC_MAX_MESSAGE_BYTES + 1).is_err());

        use clap::{CommandFactory as _, FromArgMatches as _};

        // Inspect clap's declared default and parse with `GRPC_MAX_MESSAGE_BYTES`
        // detached so ambient shell env vars cannot break this test or race with
        // concurrent unit tests.
        let cmd = Args::command();
        let grpc_arg = cmd
            .get_arguments()
            .find(|a| a.get_id() == "grpc_max_message_bytes")
            .expect("grpc_max_message_bytes argument must exist");
        assert_eq!(
            grpc_arg.get_env(),
            Some(std::ffi::OsStr::new("GRPC_MAX_MESSAGE_BYTES"))
        );
        assert_eq!(
            grpc_arg.get_default_values(),
            [std::ffi::OsStr::new(
                &jj_server_common::MAX_GRPC_MESSAGE_BYTES.to_string()
            )]
        );
        let default_matches = cmd
            .mut_arg("grpc_max_message_bytes", |a| a.env(None::<&str>))
            .try_get_matches_from(["jj-server"])
            .expect("default should parse");
        let default_parsed =
            Args::from_arg_matches(&default_matches).expect("default matches should convert");
        assert_eq!(
            default_parsed.grpc_max_message_bytes,
            jj_server_common::MAX_GRPC_MESSAGE_BYTES
        );
        let parsed_min = Args::try_parse_from(["jj-server", "--grpc-max-message-bytes", "1048576"])
            .expect("1 MiB should parse");
        assert_eq!(parsed_min.grpc_max_message_bytes, 1_048_576);
        let parsed = Args::try_parse_from(["jj-server", "--grpc-max-message-bytes", "268435456"])
            .expect("256 MiB should parse");
        assert_eq!(parsed.grpc_max_message_bytes, 268_435_456);
        let parsed_max =
            Args::try_parse_from(["jj-server", "--grpc-max-message-bytes", "536870912"])
                .expect("512 MiB should parse");
        assert_eq!(parsed_max.grpc_max_message_bytes, 536_870_912);
        for bad in ["", "   ", "abc", "0", "1048575", "536870913", "2147483648"] {
            assert!(
                Args::try_parse_from(["jj-server", "--grpc-max-message-bytes", bad]).is_err(),
                "expected --grpc-max-message-bytes {bad:?} to fail"
            );
        }
    }

    #[test]
    fn test_cli_commit_token_and_project_sa_allowlist_validation_and_help_hides_secret() {
        use clap::CommandFactory as _;

        // Verify `--commit-token-secret` sets `hide_env_values = true` and long help never prints
        // an inline `JJ_SERVER_COMMIT_TOKEN_SECRET=<value>` assignment.
        let cmd = Args::command();
        let secret_arg = cmd
            .get_arguments()
            .find(|a| a.get_id() == "commit_token_secret")
            .expect("commit_token_secret argument must exist");
        assert!(
            secret_arg.is_hide_env_values_set(),
            "--commit-token-secret must set hide_env_values = true"
        );
        let help = Args::command().render_long_help().to_string();
        assert!(
            help.contains("JJ_SERVER_COMMIT_TOKEN_SECRET"),
            "--help should document JJ_SERVER_COMMIT_TOKEN_SECRET:\n{help}"
        );
        assert!(
            !help.contains("JJ_SERVER_COMMIT_TOKEN_SECRET="),
            "--help must not render JJ_SERVER_COMMIT_TOKEN_SECRET env values:\n{help}"
        );

        // `--commit-token-ttl-secs` default, valid bounds, and out-of-range rejection even when
        // commit tokens are disabled.
        let default_args = Args::try_parse_from(["jj-server"]).unwrap();
        assert_eq!(
            default_args.commit_token_ttl_secs,
            DEFAULT_COMMIT_TOKEN_TTL_SECONDS
        );
        assert_eq!(
            Args::try_parse_from(["jj-server", "--commit-token-ttl-secs=1"])
                .unwrap()
                .commit_token_ttl_secs,
            1
        );
        assert_eq!(
            Args::try_parse_from([
                "jj-server",
                &format!("--commit-token-ttl-secs={MAX_COMMIT_TOKEN_TTL_SECONDS}")
            ])
            .unwrap()
            .commit_token_ttl_secs,
            MAX_COMMIT_TOKEN_TTL_SECONDS as u64
        );
        let over_max = (MAX_COMMIT_TOKEN_TTL_SECONDS as u64 + 1).to_string();
        for bad_ttl in ["0", over_max.as_str(), "", "   ", "abc", "-1"] {
            assert!(
                Args::try_parse_from(["jj-server", "--commit-token-ttl-secs", bad_ttl]).is_err(),
                "expected --commit-token-ttl-secs {bad_ttl:?} to be rejected"
            );
        }

        // `build_commit_token_authority` startup validation.
        assert!(
            !build_commit_token_authority(
                ScrubOnDrop(None),
                None,
                DEFAULT_COMMIT_TOKEN_TTL_SECONDS
            )
            .unwrap()
            .is_configured()
        );
        assert!(build_commit_token_authority(ScrubOnDrop(None), None, 0).is_err());
        assert!(
            build_commit_token_authority(
                ScrubOnDrop(None),
                None,
                MAX_COMMIT_TOKEN_TTL_SECONDS as u64 + 1
            )
            .is_err()
        );
        assert!(
            build_commit_token_authority(ScrubOnDrop(Some("short".into())), None, 600).is_err(),
            "short secret must fail"
        );
        assert!(
            build_commit_token_authority(
                ScrubOnDrop(Some("0123456789abcdef0123456789abcdef".into())),
                Some(PathBuf::from("   ")),
                600,
            )
            .is_err(),
            "blank --commit-token-secret-file must fail"
        );
        let configured = build_commit_token_authority(
            ScrubOnDrop(Some("0123456789abcdef0123456789abcdef".into())),
            None,
            600,
        )
        .unwrap();
        assert!(configured.is_configured());
        let commit_only_layer = ServerAuthLayer::new_with_commit_tokens(
            ServerAuthConfig::default(),
            Arc::new(configured),
        )
        .unwrap();
        assert!(
            commit_only_layer.is_enabled(),
            "commit-token-only ServerAuthLayer must report auth enabled"
        );
        assert!(
            jj_server::auth::enforce_bind_auth_policy(
                "0.0.0.0",
                commit_only_layer.is_enabled(),
                false,
            )
            .is_ok()
        );

        // `--project-sa-allowlist` CLI parsing and startup gating.
        let acl_args = Args::try_parse_from([
            "jj-server",
            "--project-sa-allowlist=proj-a=ns1/sa1;*=sys/admin",
        ])
        .unwrap();
        assert_eq!(
            acl_args.project_sa_allowlist.as_deref(),
            Some("proj-a=ns1/sa1;*=sys/admin")
        );
        assert!(
            resolve_project_access_policy(acl_args.project_sa_allowlist.clone(), false)
                .unwrap_err()
                .contains("--auth-k8s-tokenreview-url")
        );
        assert!(resolve_project_access_policy(Some("proj-a=ns1/sa1,".into()), true).is_err());
        let policy = resolve_project_access_policy(acl_args.project_sa_allowlist, true)
            .unwrap()
            .expect("policy should be parsed");
        assert!(policy.is_service_account_allowed("proj-a", "system:serviceaccount:ns1:sa1"));
        assert!(!policy.is_service_account_allowed("proj-b", "system:serviceaccount:ns1:sa1"));
        assert!(policy.is_service_account_allowed("proj-b", "system:serviceaccount:sys:admin"));
    }

    #[test]
    fn test_enforce_metrics_listen_auth_policy() {
        assert!(enforce_metrics_listen_auth_policy(None, false, false).is_ok());

        for loopback in ["127.0.0.1:0", "127.0.1.1:50052", "[::1]:50052"] {
            let addr: std::net::SocketAddr = loopback.parse().unwrap();
            assert!(enforce_metrics_listen_auth_policy(Some(addr), false, false).is_ok());
        }

        for remote in ["0.0.0.0:0", "0.0.0.0:50052", "[::]:50052", "10.0.0.5:50052"] {
            let addr: std::net::SocketAddr = remote.parse().unwrap();
            let err = enforce_metrics_listen_auth_policy(Some(addr), false, false)
                .expect_err("non-loopback --metrics-listen without auth must fail closed");
            assert!(err.contains("--metrics-listen"));
            assert!(err.contains("jj_server.v1.Admin"));
            assert!(enforce_metrics_listen_auth_policy(Some(addr), true, false).is_ok());
            assert!(enforce_metrics_listen_auth_policy(Some(addr), false, true).is_ok());
        }
    }

    #[test]
    fn test_cli_workspaces_repo_cache_entries_defaults_to_zero() {
        let default_args = Args::try_parse_from(["jj-server"]).unwrap();
        assert_eq!(default_args.workspaces_repo_cache_entries, 0);

        let enabled_args =
            Args::try_parse_from(["jj-server", "--workspaces-repo-cache-entries=64"]).unwrap();
        assert_eq!(enabled_args.workspaces_repo_cache_entries, 64);

        let disabled_args =
            Args::try_parse_from(["jj-server", "--workspaces-repo-cache-entries=0"]).unwrap();
        assert_eq!(disabled_args.workspaces_repo_cache_entries, 0);

        for bad in ["-1", "abc"] {
            assert!(
                Args::try_parse_from([
                    "jj-server",
                    &format!("--workspaces-repo-cache-entries={bad}"),
                ])
                .is_err(),
                "expected --workspaces-repo-cache-entries={bad} to fail"
            );
        }
    }
}
