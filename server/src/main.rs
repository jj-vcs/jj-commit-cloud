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

//! Entrypoint and CLI wiring for the `jj-cc-server` gRPC server.
//!
//! # Authority and Crash-Safety Ordering
//! Pairs a durable [`MetadataStore`] (`memory`, `sqlite`, or `spanner`) with a
//! content-addressed [`BlobStore`] (`memory`, `local`, or `gcs`) inside [`CompositeStore`]
//! with `validate_dependencies` enabled before serving gRPC traffic. Refuses to start
//! `--store-type=spanner` without an explicit blob store so metadata never outlives
//! throwaway in-memory blobs.
//!
//! # Security and Network Boundaries
//! Loads optional Bearer tokens from `--auth-token` / `--auth-token-file`, scrubs raw
//! secret buffers after building [`BearerAuthInterceptor`], fails closed on empty token
//! specs or unauthenticated non-loopback binds (unless `--allow-unauthenticated`), and
//! exposes gRPC health probes and `ServerInfoService` unauthenticated for readiness
//! and deploy-version checks.

use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use clap::{Parser, ValueEnum};
use tonic::transport::Server;
use tracing::{info, warn};
use tracing_subscriber::{layer::SubscriberExt, util::SubscriberInitExt};

use cc_common::backend::backend_service_server::BackendServiceServer;
use cc_common::op_store::op_store_service_server::OpStoreServiceServer;
use cc_common::server_info::server_info_service_server::ServerInfoServiceServer;
use cc_common::workspace::workspace_service_server::WorkspaceServiceServer;
use jj_commit_cloud_server::auth::{
    BearerAuthInterceptor, load_tokens_from_file, resolve_listen_addrs, scrub_tokens,
};
use jj_commit_cloud_server::backend::{
    CommitCloudBackendService, DEFAULT_STREAM_SPILL_BUDGET_BYTES,
    DEFAULT_WRITE_STREAM_SPILL_THRESHOLD_BYTES,
};
use jj_commit_cloud_server::op_store::CommitCloudOpStoreService;
use jj_commit_cloud_server::server_info::{self, CommitCloudServerInfoService};
use jj_commit_cloud_server::store::gcsblob::{normalize_bucket_identifiers, validate_gcs_endpoint};
use jj_commit_cloud_server::store::{
    BlobStore, CompositeStore, CompositeStoreConfig, GcsBlobStore, GcsConnectConfig,
    LocalFsBlobStore, MemoryBlobStore, MemoryMetadataStore, MetadataStore, ReplicatedBlobStore,
    ReplicatedBlobStoreConfig, SpannerConnectConfig, SpannerMetadataStore, SqliteMetadataStore,
    verify_git_blob_sha1,
};
use jj_commit_cloud_server::workspace::CommitCloudWorkspaceService;

/// Metadata storage backend to run the server against.
#[derive(Copy, Clone, Debug, Eq, PartialEq, ValueEnum)]
enum StoreType {
    Memory,
    Sqlite,
    Spanner,
}

/// Content-addressed blob storage backend.
#[derive(Copy, Clone, Debug, Eq, PartialEq, ValueEnum)]
enum BlobStoreType {
    Memory,
    Local,
    Gcs,
}

/// Upper bound for `--inline-blob-threshold-bytes` (4 MiB), matching the streaming upload
/// spill threshold and staying well under Cloud Spanner's 10 MiB column limit.
const MAX_INLINE_BLOB_THRESHOLD_BYTES: usize = DEFAULT_WRITE_STREAM_SPILL_THRESHOLD_BYTES;

/// Default value for `--stream-spill-budget-mb` (1024 MiB = 1 GiB).
const DEFAULT_STREAM_SPILL_BUDGET_MB: u64 = DEFAULT_STREAM_SPILL_BUDGET_BYTES / (1024 * 1024);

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

// No Debug derive: `auth_tokens` holds secrets.
#[derive(Parser)]
#[command(name = "jj-cc-server", about = "jj Commit Cloud Server")]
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

    /// Blob storage backend type (auto-detected from --gcs-bucket, --blob-path, and --store-type
    /// if omitted; required with --store-type=spanner unless --gcs-bucket or --blob-path is set)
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
    /// (`0` disables cross-request namespace caching by default)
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

    /// Optional directory for temporary `WriteFileStream` upload spill files and large-blob
    /// async write fan-out staging files (defaults to the OS temp directory when unset)
    #[arg(long, env = "SPILL_DIR")]
    spill_dir: Option<PathBuf>,

    /// Path to SQLite database file (defaults to ~/.jj-cc-server/commit_cloud.db)
    #[arg(long, env = "SQLITE_PATH")]
    sqlite_path: Option<PathBuf>,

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
        env = "JJ_CC_SERVER_AUTH_TOKEN",
        value_delimiter = ',',
        hide_env_values = true
    )]
    auth_tokens: Vec<String>,

    /// Path to a file containing Bearer token(s) (newline- or comma-separated)
    #[arg(long = "auth-token-file", env = "JJ_CC_SERVER_AUTH_TOKEN_FILE")]
    auth_token_file: Option<std::path::PathBuf>,

    /// Allow binding to a non-loopback `--host` without Bearer authentication (for example
    /// behind Cloud Run IAM, Identity-Aware Proxy, or an isolated container network)
    #[arg(long, env = "JJ_CC_ALLOW_UNAUTHENTICATED")]
    allow_unauthenticated: bool,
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

/// Disables inner Cloud Storage SDK retries on initial read and probe requests only when
/// `ReplicatedBlobStore` will actively own peer failover or visibility retries. Primary upload
/// retries (`if_generation_match(0)`) and mid-stream download resume remain active in all modes.
/// Single-bucket cache-only wrapping performs zero replication retries, so keeping initial read
/// retries enabled on the inner client preserves a single retry owner.
fn should_disable_primary_read_retries(has_distinct_peer: bool, replication_retry_ms: u64) -> bool {
    has_distinct_peer || replication_retry_ms > 0
}

fn default_server_data_dir() -> PathBuf {
    std::env::home_dir()
        .unwrap_or_else(|| PathBuf::from("."))
        .join(".jj-cc-server")
}

#[derive(Clone, Debug, Eq, PartialEq)]
enum ResolvedBlobStore {
    Memory,
    Local(PathBuf),
    Gcs,
}

fn resolve_blob_store(
    store_type: StoreType,
    resolved_sqlite_path: &Path,
    blob_store: Option<BlobStoreType>,
    has_gcs_bucket: bool,
    blob_path: Option<&Path>,
    default_data_dir: &Path,
) -> ResolvedBlobStore {
    let sqlite_is_memory =
        store_type == StoreType::Sqlite && resolved_sqlite_path == Path::new(":memory:");
    let effective_blob_store = blob_store.unwrap_or(if has_gcs_bucket {
        BlobStoreType::Gcs
    } else if blob_path.is_some() {
        BlobStoreType::Local
    } else {
        match store_type {
            StoreType::Memory => BlobStoreType::Memory,
            StoreType::Sqlite if sqlite_is_memory => BlobStoreType::Memory,
            // Spanner startup rejects a missing --blob-store, --gcs-bucket, and --blob-path
            // above, so the Spanner arm is unreachable without explicit flags.
            StoreType::Sqlite | StoreType::Spanner => BlobStoreType::Local,
        }
    });
    match effective_blob_store {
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
    }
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

#[tokio::main]
async fn main() {
    if let Err(e) = run().await {
        eprintln!("Error: {e}");
        std::process::exit(1);
    }
}

async fn run() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::registry()
        .with(tracing_subscriber::fmt::layer())
        .with(
            tracing_subscriber::EnvFilter::from_default_env()
                .add_directive("jj_cc_server=info".parse()?)
                .add_directive("jj_commit_cloud_server=info".parse()?),
        )
        .init();

    let mut args = Args::parse();
    args.sqlite_path = args
        .sqlite_path
        .filter(|p| !p.as_os_str().is_empty() && p.to_str().is_none_or(|s| !s.trim().is_empty()));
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
    args.spanner_database = args
        .spanner_database
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());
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
        || std::env::var_os("JJ_CC_SERVER_AUTH_TOKEN").is_some();
    if auth_requested && !auth.is_enabled() {
        return Err(
            "--auth-token (or JJ_CC_SERVER_AUTH_TOKEN) is set but contains no non-empty \
                    token; unset it to run without authentication"
                .into(),
        );
    }
    let listen_addrs = resolve_listen_addrs(
        &args.host,
        args.port,
        auth.is_enabled(),
        args.allow_unauthenticated,
    )
    .await?;
    if auth.is_enabled() {
        info!("Bearer token authentication enabled for gRPC services");
    } else {
        warn!("Bearer token authentication disabled: gRPC services accept any caller");
    }

    let default_data_dir = default_server_data_dir();
    let resolved_sqlite_path = args
        .sqlite_path
        .clone()
        .unwrap_or_else(|| default_data_dir.join("commit_cloud.db"));
    let gcs_bucket = args.gcs_bucket.as_deref().and_then(|raw| {
        if raw.bytes().any(|b| b.is_ascii_control()) {
            Some(raw.to_string())
        } else {
            let trimmed = raw.trim();
            if trimmed.is_empty() {
                None
            } else {
                Some(trimmed.to_string())
            }
        }
    });
    let has_gcs_bucket = gcs_bucket.is_some();
    let has_blob_path = args.blob_path.is_some();

    let spanner_database = if args.store_type == StoreType::Spanner {
        let database = args.spanner_database.clone().ok_or(
            "--spanner-database (or SPANNER_DATABASE) is required when --store-type=spanner",
        )?;
        // Durable metadata over a silent in-memory blob default would lose file contents
        // on restart while commits and trees still reference them.
        if args.blob_store.is_none() && !has_gcs_bucket && !has_blob_path {
            return Err("--store-type=spanner requires an explicit blob store: set \
                        --gcs-bucket (GCS_BUCKET) or --blob-path (BLOB_PATH), or pass \
                        --blob-store=memory (BLOB_STORE=memory) for throwaway tests"
                .into());
        }
        Some(database)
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
        args.blob_path.as_deref(),
        &default_data_dir,
    );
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

    // Disable initial read retries only when ReplicatedBlobStore will own peer failover or
    // visibility retries. Primary upload retries and mid-stream download resume always stay
    // enabled; single-bucket cache-only wrapping performs zero retries, so initial read retries
    // stay enabled on the inner client as the sole retry owner.
    if let Some((cfg, location_uri)) = primary_gcs_config.as_mut() {
        let has_distinct_peer = gcs_peer_configs.iter().any(|(_, loc)| loc != location_uri)
            || local_peer_specs.iter().any(|(loc, _)| loc != location_uri);
        cfg.disable_read_retries =
            should_disable_primary_read_retries(has_distinct_peer, args.gcs_replication_retry_ms);
    }

    let metadata_store: Arc<dyn MetadataStore> = match args.store_type {
        StoreType::Memory => Arc::new(MemoryMetadataStore::new()),
        StoreType::Sqlite => {
            info!(
                "Opening SQLite metadata store at {}",
                resolved_sqlite_path.display()
            );
            Arc::new(SqliteMetadataStore::open(&resolved_sqlite_path)?)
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
            Arc::new(SpannerMetadataStore::connect(&cfg).await?)
        }
    };
    if matches!(resolved_blob_store, ResolvedBlobStore::Memory)
        && args.store_type != StoreType::Memory
    {
        warn!("Blob payloads are kept in memory and are lost on restart");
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
    for (cfg, location_uri) in gcs_peer_configs {
        if !seen_peer_locations.insert(location_uri.clone()) {
            info!("Skipping local or duplicate peer Cloud Storage bucket '{location_uri}'");
            continue;
        }
        info!("Registering peer Cloud Storage bucket '{location_uri}'");
        peer_stores.push(Arc::new(GcsBlobStore::connect(&cfg).await?));
    }
    for (loc_uri, dir_str) in local_peer_specs {
        if !seen_peer_locations.insert(loc_uri.clone()) {
            info!("Skipping local or duplicate peer local blob directory '{loc_uri}'");
            continue;
        }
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
            Arc::new(ReplicatedBlobStore::new(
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
            ))
        } else {
            primary_blob_store
        };

    let store = Arc::new(CompositeStore::with_config(
        metadata_store,
        blob_store,
        CompositeStoreConfig {
            inline_blob_threshold: args.inline_blob_threshold_bytes,
            validate_dependencies: true,
            registered_projects_cache_capacity: args.server_project_cache_entries,
        },
    ));

    let (mut health_reporter, health_service) = tonic_health::server::health_reporter();
    health_reporter
        .set_service_status("", tonic_health::ServingStatus::Serving)
        .await;
    health_reporter
        .set_serving::<BackendServiceServer<CommitCloudBackendService>>()
        .await;
    health_reporter
        .set_serving::<OpStoreServiceServer<CommitCloudOpStoreService>>()
        .await;
    health_reporter
        .set_serving::<WorkspaceServiceServer<CommitCloudWorkspaceService>>()
        .await;
    health_reporter
        .set_serving::<ServerInfoServiceServer<CommitCloudServerInfoService>>()
        .await;

    let listener = tokio::net::TcpListener::bind(listen_addrs.as_slice()).await?;
    let local_addr = listener.local_addr()?;
    info!("jj-cc-server build commit: {}", server_info::BUILD_COMMIT);
    info!("jj-cc-server listening on {}", local_addr);

    let incoming = tokio_stream::wrappers::TcpListenerStream::new(listener);
    let mut backend_service = CommitCloudBackendService::new(store.clone())
        .with_stream_spill_budget_bytes(stream_spill_budget_bytes);
    if let Some(spill_dir) = args.spill_dir {
        info!(
            "Using upload spill directory {} (budget: {} MiB)",
            spill_dir.display(),
            args.stream_spill_budget_mb
        );
        backend_service = backend_service.with_spill_dir(spill_dir);
    }
    let op_store_service = CommitCloudOpStoreService::new(store.clone());
    let workspace_service = CommitCloudWorkspaceService::new(store);

    Server::builder()
        .http2_max_header_list_size(64 * 1024)
        .add_service(health_service)
        .add_service(ServerInfoServiceServer::new(
            CommitCloudServerInfoService::default(),
        ))
        .add_service(tonic::service::interceptor::InterceptedService::new(
            BackendServiceServer::new(backend_service)
                .max_decoding_message_size(cc_common::MAX_GRPC_MESSAGE_BYTES)
                .max_encoding_message_size(cc_common::MAX_GRPC_MESSAGE_BYTES),
            auth.clone(),
        ))
        .add_service(tonic::service::interceptor::InterceptedService::new(
            OpStoreServiceServer::new(op_store_service)
                .max_decoding_message_size(cc_common::MAX_GRPC_MESSAGE_BYTES)
                .max_encoding_message_size(cc_common::MAX_GRPC_MESSAGE_BYTES),
            auth.clone(),
        ))
        .add_service(tonic::service::interceptor::InterceptedService::new(
            WorkspaceServiceServer::new(workspace_service)
                .max_decoding_message_size(cc_common::MAX_GRPC_MESSAGE_BYTES)
                .max_encoding_message_size(cc_common::MAX_GRPC_MESSAGE_BYTES),
            auth,
        ))
        .serve_with_incoming_shutdown(incoming, shutdown_signal())
        .await?;

    Ok(())
}

/// Resolves on SIGINT (Ctrl-C) or SIGTERM. `docker stop`, Kubernetes, and systemd
/// send SIGTERM; as PID 1 in a container the server would otherwise ignore it and be
/// killed after the grace period with exit code 137.
async fn shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let mut sigterm = match signal(SignalKind::terminate()) {
            Ok(s) => s,
            Err(e) => {
                warn!("Failed to install SIGTERM handler: {e}; only SIGINT will stop the server");
                let _ = tokio::signal::ctrl_c().await;
                info!("SIGINT received, shutting down gracefully...");
                return;
            }
        };
        tokio::select! {
            r = tokio::signal::ctrl_c() => match r {
                Ok(()) => info!("SIGINT received, shutting down gracefully..."),
                Err(e) => warn!("Failed to listen for SIGINT: {e}, shutting down..."),
            },
            _ = sigterm.recv() => info!("SIGTERM received, shutting down gracefully..."),
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
        info!("Shutdown signal received, shutting down gracefully...");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_cli_spanner_emulator_flag_defaults_false_and_parses_true() {
        let default_args = Args::try_parse_from(["jj-cc-server"]).unwrap();
        assert!(!default_args.spanner_emulator);
        assert_eq!(default_args.server_project_cache_entries, 0);

        let emu_args = Args::try_parse_from([
            "jj-cc-server",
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
            "jj-cc-server",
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
        let no_ep_args = Args::try_parse_from(["jj-cc-server", "--spanner-emulator"]).unwrap();
        let err = build_spanner_connect_config(&no_ep_args, db.clone(), None, None).unwrap_err();
        assert!(
            err.contains("--spanner-endpoint") && err.contains("SPANNER_EMULATOR_HOST"),
            "unexpected error: {err}"
        );

        // Same when `--spanner-auto-migrate` is enabled and endpoint is blank whitespace.
        let blank_ep_args = Args::try_parse_from([
            "jj-cc-server",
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
        let default_args = Args::try_parse_from(["jj-cc-server"]).unwrap();
        let err =
            build_spanner_connect_config(&default_args, db.clone(), None, Some("127.0.0.1:9020"))
                .unwrap_err();
        assert!(err.contains("data endpoint"), "unexpected error: {err}");

        // TLS-only Omni config also ignores `SPANNER_EMULATOR_REST_HOST`.
        let tls_args = Args::try_parse_from([
            "jj-cc-server",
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
        let at_max = Args::try_parse_from(["jj-cc-server", &max_arg]).unwrap();
        assert_eq!(
            at_max.inline_blob_threshold_bytes,
            MAX_INLINE_BLOB_THRESHOLD_BYTES
        );

        let over_arg = format!(
            "--inline-blob-threshold-bytes={}",
            MAX_INLINE_BLOB_THRESHOLD_BYTES + 1
        );
        let err = Args::try_parse_from(["jj-cc-server", &over_arg])
            .err()
            .expect("value above 4 MiB must be rejected");
        assert!(
            err.to_string().contains("exceeds maximum allowed value"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn test_cli_blob_cache_mb_defaults_to_zero_and_validates_overrides() {
        let default_args = Args::try_parse_from(["jj-cc-server"]).unwrap();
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

        let opt_in_mb = Args::try_parse_from(["jj-cc-server", "--blob-cache-mb=64"]).unwrap();
        assert_eq!(opt_in_mb.blob_cache_mb, 64);
        assert_eq!(
            resolve_blob_cache_capacity_bytes(opt_in_mb.blob_cache_mb, opt_in_mb.blob_cache_bytes)
                .unwrap(),
            64 * 1024 * 1024
        );

        let opt_in_bytes =
            Args::try_parse_from(["jj-cc-server", "--blob-cache-bytes=4096"]).unwrap();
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
        let default_dir = Path::new("/var/lib/jj-cc-server");
        let sqlite_mem = Path::new(":memory:");
        let sqlite_file = Path::new("/tmp/commit_cloud.db");
        let explicit_blobs = Path::new("/tmp/custom-blobs");

        // --store-type=sqlite --sqlite-path=:memory: defaults to in-memory blobs.
        assert_eq!(
            resolve_blob_store(
                StoreType::Sqlite,
                sqlite_mem,
                None,
                false,
                None,
                default_dir
            ),
            ResolvedBlobStore::Memory
        );
        // Explicit --blob-store=local without --blob-path falls back to default data dir,
        // never `./:memory:.blobs`.
        assert_eq!(
            resolve_blob_store(
                StoreType::Sqlite,
                sqlite_mem,
                Some(BlobStoreType::Local),
                false,
                None,
                default_dir
            ),
            ResolvedBlobStore::Local(default_dir.join("blobs"))
        );
        // Explicit --blob-path uses Local with that exact path even for :memory: SQLite.
        assert_eq!(
            resolve_blob_store(
                StoreType::Sqlite,
                sqlite_mem,
                None,
                false,
                Some(explicit_blobs),
                default_dir
            ),
            ResolvedBlobStore::Local(explicit_blobs.to_path_buf())
        );
        // File-backed SQLite still derives a sibling `<db>.blobs` directory by default.
        assert_eq!(
            resolve_blob_store(
                StoreType::Sqlite,
                sqlite_file,
                None,
                false,
                None,
                default_dir
            ),
            ResolvedBlobStore::Local(PathBuf::from("/tmp/commit_cloud.db.blobs"))
        );
        // Memory metadata defaults to Memory blobs; Spanner with explicit local falls back to
        // default data dir; a Cloud Storage bucket selects Gcs.
        assert_eq!(
            resolve_blob_store(
                StoreType::Memory,
                sqlite_file,
                None,
                false,
                None,
                default_dir
            ),
            ResolvedBlobStore::Memory
        );
        assert_eq!(
            resolve_blob_store(
                StoreType::Spanner,
                sqlite_file,
                Some(BlobStoreType::Local),
                false,
                None,
                default_dir
            ),
            ResolvedBlobStore::Local(default_dir.join("blobs"))
        );
        assert_eq!(
            resolve_blob_store(
                StoreType::Spanner,
                sqlite_file,
                None,
                true,
                None,
                default_dir
            ),
            ResolvedBlobStore::Gcs
        );
    }

    #[test]
    fn test_primary_read_retries_stay_enabled_for_single_bucket_cache_only() {
        // Single-bucket opt-in cache (`--blob-cache-mb` / `--blob-cache-bytes` with no peers and
        // default `--gcs-replication-retry-ms=0`) wraps in `ReplicatedBlobStore` with zero
        // replication retries, so initial read retries stay active on the inner client as the sole
        // retry owner.
        let cache_only_mb = Args::try_parse_from(["jj-cc-server", "--blob-cache-mb=64"]).unwrap();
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
            Args::try_parse_from(["jj-cc-server", "--blob-cache-bytes=4096"]).unwrap();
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
    fn test_cli_stream_spill_budget_and_spill_dir_flags_and_validation() {
        let default_args = Args::try_parse_from(["jj-cc-server"]).unwrap();
        assert_eq!(
            default_args.stream_spill_budget_mb,
            DEFAULT_STREAM_SPILL_BUDGET_MB
        );
        assert_eq!(default_args.spill_dir, None);

        let custom_args = Args::try_parse_from([
            "jj-cc-server",
            "--stream-spill-budget-mb=256",
            "--spill-dir=/var/tmp/jj-cc-spills",
        ])
        .unwrap();
        assert_eq!(custom_args.stream_spill_budget_mb, 256);
        assert_eq!(
            custom_args.spill_dir,
            Some(PathBuf::from("/var/tmp/jj-cc-spills"))
        );

        let zero_args =
            Args::try_parse_from(["jj-cc-server", "--stream-spill-budget-mb=0"]).unwrap();
        assert_eq!(zero_args.stream_spill_budget_mb, 0);

        let overflow_arg = format!("--stream-spill-budget-mb={}", u64::MAX);
        let err = Args::try_parse_from(["jj-cc-server", &overflow_arg])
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
}
