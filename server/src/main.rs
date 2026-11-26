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
//! content-addressed [`BlobStore`] (`memory` or `local`) inside [`CompositeStore`]
//! with `validate_dependencies` enabled before serving gRPC traffic. Refuses to start
//! `--store-type=spanner` without an explicit blob store so metadata never outlives
//! throwaway in-memory blobs.
//!
//! # Security and Network Boundaries
//! Loads optional Bearer tokens from `--auth-token` / `--auth-token-file`, scrubs raw
//! secret buffers after building [`BearerAuthInterceptor`], fails closed on empty token
//! specs or unauthenticated non-loopback binds (unless `--allow-unauthenticated`), and
//! exposes gRPC health probes unauthenticated for readiness checks.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use clap::{Parser, ValueEnum};
use tonic::transport::Server;
use tracing::{info, warn};
use tracing_subscriber::{layer::SubscriberExt, util::SubscriberInitExt};

use cc_common::backend::backend_service_server::BackendServiceServer;
use cc_common::op_store::op_store_service_server::OpStoreServiceServer;
use cc_common::workspace::workspace_service_server::WorkspaceServiceServer;
use jj_commit_cloud_server::auth::{
    BearerAuthInterceptor, load_tokens_from_file, resolve_listen_addrs, scrub_tokens,
};
use jj_commit_cloud_server::backend::{
    CommitCloudBackendService, DEFAULT_STREAM_SPILL_BUDGET_BYTES,
    DEFAULT_WRITE_STREAM_SPILL_THRESHOLD_BYTES,
};
use jj_commit_cloud_server::op_store::CommitCloudOpStoreService;
use jj_commit_cloud_server::store::{
    BlobStore, CompositeStore, CompositeStoreConfig, LocalFsBlobStore, MemoryBlobStore,
    MemoryMetadataStore, MetadataStore, SpannerConnectConfig, SpannerMetadataStore,
    SqliteMetadataStore,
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

    /// Blob storage backend type (auto-detected from store-type and --blob-path if omitted;
    /// required with --store-type=spanner unless --blob-path is set)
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

    /// Server-wide disk budget in MiB for temporary files spilled by `WriteFileStream`
    /// uploads (`0` rejects all disk spills)
    #[arg(
        long,
        env = "STREAM_SPILL_BUDGET_MB",
        default_value_t = DEFAULT_STREAM_SPILL_BUDGET_MB,
        value_parser = parse_stream_spill_budget_mb
    )]
    stream_spill_budget_mb: u64,

    /// Optional directory for temporary `WriteFileStream` upload spill files (defaults to the
    /// OS temp directory when unset)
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

fn default_server_data_dir() -> PathBuf {
    std::env::home_dir()
        .unwrap_or_else(|| PathBuf::from("."))
        .join(".jj-cc-server")
}

#[derive(Clone, Debug, Eq, PartialEq)]
enum ResolvedBlobStore {
    Memory,
    Local(PathBuf),
}

fn resolve_blob_store(
    store_type: StoreType,
    resolved_sqlite_path: &Path,
    blob_store: Option<BlobStoreType>,
    blob_path: Option<&Path>,
    default_data_dir: &Path,
) -> ResolvedBlobStore {
    let sqlite_is_memory =
        store_type == StoreType::Sqlite && resolved_sqlite_path == Path::new(":memory:");
    let effective_blob_store = blob_store.unwrap_or(if blob_path.is_some() {
        BlobStoreType::Local
    } else {
        match store_type {
            StoreType::Memory => BlobStoreType::Memory,
            StoreType::Sqlite if sqlite_is_memory => BlobStoreType::Memory,
            // Spanner startup rejects a missing --blob-store and --blob-path above.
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
    let has_blob_path = args.blob_path.is_some();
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
            let database = args.spanner_database.clone().ok_or(
                "--spanner-database (or SPANNER_DATABASE) is required when --store-type=spanner",
            )?;
            // Durable metadata over a silent in-memory blob default would lose file contents
            // on restart while commits and trees still reference them.
            if args.blob_store.is_none() && !has_blob_path {
                return Err("--store-type=spanner requires an explicit blob store: set \
                            --blob-path (BLOB_PATH), or pass \
                            --blob-store=memory (BLOB_STORE=memory) for throwaway tests"
                    .into());
            }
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
    let resolved_blob_store = resolve_blob_store(
        args.store_type,
        &resolved_sqlite_path,
        args.blob_store,
        args.blob_path.as_deref(),
        &default_data_dir,
    );
    if matches!(resolved_blob_store, ResolvedBlobStore::Memory)
        && args.store_type != StoreType::Memory
    {
        warn!("Blob payloads are kept in memory and are lost on restart");
    }

    let blob_store: Arc<dyn BlobStore> = match resolved_blob_store {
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

    let listener = tokio::net::TcpListener::bind(listen_addrs.as_slice()).await?;
    let local_addr = listener.local_addr()?;
    info!("jj-cc-server listening on {}", local_addr);

    let incoming = tokio_stream::wrappers::TcpListenerStream::new(listener);
    let stream_spill_budget_bytes = args.stream_spill_budget_mb * 1024 * 1024;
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

async fn shutdown_signal() {
    #[cfg(unix)]
    {
        let mut sigterm = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .expect("installing SIGTERM handler should succeed");
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {
                info!("SIGINT received, shutting down...");
            }
            _ = sigterm.recv() => {
                info!("SIGTERM received, shutting down...");
            }
        }
    }
    #[cfg(not(unix))]
    {
        match tokio::signal::ctrl_c().await {
            Ok(()) => info!("Shutdown signal received, shutting down..."),
            Err(e) => tracing::warn!("Failed to listen for shutdown signal: {e}, shutting down..."),
        }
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
    fn test_resolve_blob_store_handles_sqlite_memory_without_literal_memory_blobs_dir() {
        let default_dir = Path::new("/var/lib/jj-cc-server");
        let sqlite_mem = Path::new(":memory:");
        let sqlite_file = Path::new("/tmp/commit_cloud.db");
        let explicit_blobs = Path::new("/tmp/custom-blobs");

        // --store-type=sqlite --sqlite-path=:memory: defaults to in-memory blobs.
        assert_eq!(
            resolve_blob_store(StoreType::Sqlite, sqlite_mem, None, None, default_dir),
            ResolvedBlobStore::Memory
        );
        // Explicit --blob-store=local without --blob-path falls back to default data dir,
        // never `./:memory:.blobs`.
        assert_eq!(
            resolve_blob_store(
                StoreType::Sqlite,
                sqlite_mem,
                Some(BlobStoreType::Local),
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
                Some(explicit_blobs),
                default_dir
            ),
            ResolvedBlobStore::Local(explicit_blobs.to_path_buf())
        );
        // File-backed SQLite still derives a sibling `<db>.blobs` directory by default.
        assert_eq!(
            resolve_blob_store(StoreType::Sqlite, sqlite_file, None, None, default_dir),
            ResolvedBlobStore::Local(PathBuf::from("/tmp/commit_cloud.db.blobs"))
        );
        // Memory metadata defaults to Memory blobs; Spanner with explicit local falls back to
        // default data dir.
        assert_eq!(
            resolve_blob_store(StoreType::Memory, sqlite_file, None, None, default_dir),
            ResolvedBlobStore::Memory
        );
        assert_eq!(
            resolve_blob_store(
                StoreType::Spanner,
                sqlite_file,
                Some(BlobStoreType::Local),
                None,
                default_dir
            ),
            ResolvedBlobStore::Local(default_dir.join("blobs"))
        );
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
