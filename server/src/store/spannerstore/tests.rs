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

use super::codec::*;
use super::objects::{
    MAX_SPANNER_TREE_ENTRY_NAME_BYTES, MAX_TREE_ENTRIES_PER_BATCH, MAX_TREE_MUTATION_BATCH_BYTES,
    estimate_tree_entry_mutation_bytes, estimate_tree_parent_mutation_bytes,
    plan_tree_entry_batches,
};
use super::repo::*;
use super::schema::*;
use super::*;

use crate::store::StoreError;
use google_cloud_gax::error::rpc::{Code as RpcCode, Status as RpcStatus};
use google_cloud_spanner::key;
use google_cloud_spanner::key::KeySet;
use google_cloud_spanner::mutation::Mutation;
use jj_server_common::backend::{File, TreeEntry, TreeValue, tree_value};
use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;

fn service_error(code: RpcCode) -> google_cloud_spanner::Error {
    google_cloud_gax::error::Error::service(
        RpcStatus::default().set_code(code).set_message("injected"),
    )
}

#[test]
fn spanner_errors_map_to_retryable_and_specific_codes() {
    let cases = [
        (RpcCode::Aborted, tonic::Code::Unavailable),
        (RpcCode::Unavailable, tonic::Code::Unavailable),
        // Without an active client RPC deadline, internal Spanner DEADLINE_EXCEEDED stays
        // retryable as UNAVAILABLE.
        (RpcCode::DeadlineExceeded, tonic::Code::Unavailable),
        (RpcCode::ResourceExhausted, tonic::Code::ResourceExhausted),
        (RpcCode::PermissionDenied, tonic::Code::PermissionDenied),
        // Backend storage auth failures map to Internal so clients are not misled about their
        // own bearer token and server metrics still record request latency.
        (RpcCode::Unauthenticated, tonic::Code::Internal),
        (RpcCode::InvalidArgument, tonic::Code::InvalidArgument),
        (RpcCode::Internal, tonic::Code::Internal),
    ];
    for (spanner_code, grpc_code) in cases {
        let status = tonic::Status::from(map_spanner_err(service_error(spanner_code)));
        assert_eq!(
            status.code(),
            grpc_code,
            "Spanner {spanner_code:?}: {status:?}"
        );
        assert!(
            !status.message().contains("injected"),
            "Spanner {spanner_code:?} leaked raw backend detail: {:?}",
            status.message()
        );
    }
}

#[tokio::test]
async fn build_statement_with_deadline_fails_fast_when_expired() {
    let builder = google_cloud_spanner::statement::Statement::builder("SELECT 1");
    assert!(build_statement_with_deadline(builder).is_ok());

    let expired = std::time::Instant::now()
        .checked_sub(Duration::from_millis(10))
        .unwrap_or_else(std::time::Instant::now);
    let res = crate::resilience::with_rpc_deadline(Some(expired), async {
        build_statement_with_deadline(google_cloud_spanner::statement::Statement::builder(
            "SELECT 1",
        ))
    })
    .await;
    assert!(matches!(res, Err(StoreError::DeadlineExceeded(_))));
}

#[tokio::test]
async fn spanner_timeout_and_deadline_exceeded_require_active_rpc_deadline() {
    // Without an active client RPC deadline, both local GAX timeouts and Spanner
    // DEADLINE_EXCEEDED stay retryable as StoreError::Unavailable.
    let no_dl_timeout = map_spanner_err(google_cloud_gax::error::Error::timeout(
        "local attempt timeout",
    ));
    assert!(
        matches!(no_dl_timeout, StoreError::Unavailable(_)),
        "expected Unavailable without RPC deadline, got {no_dl_timeout:?}"
    );
    assert_eq!(
        tonic::Status::from(no_dl_timeout).code(),
        tonic::Code::Unavailable
    );

    let no_dl_rpc = map_spanner_err(service_error(RpcCode::DeadlineExceeded));
    assert!(
        matches!(no_dl_rpc, StoreError::Unavailable(_)),
        "expected Unavailable without RPC deadline, got {no_dl_rpc:?}"
    );
    assert_eq!(
        tonic::Status::from(no_dl_rpc).code(),
        tonic::Code::Unavailable
    );

    // With a long active RPC deadline that still has remaining budget, an internal Spanner
    // timeout or early DEADLINE_EXCEEDED stays retryable as StoreError::Unavailable unless the
    // caller explicitly tightened the Spanner transaction timeout below RW_TRANSACTION_TIMEOUT.
    let active_dl = std::time::Instant::now() + Duration::from_secs(60);
    crate::resilience::with_rpc_deadline(Some(active_dl), async {
        let internal_local = map_spanner_err(google_cloud_gax::error::Error::timeout(
            "internal 30s tx timeout",
        ));
        assert!(matches!(internal_local, StoreError::Unavailable(_)));
        assert_eq!(
            tonic::Status::from(internal_local).code(),
            tonic::Code::Unavailable
        );

        let internal_rpc = map_spanner_err(service_error(RpcCode::DeadlineExceeded));
        assert!(matches!(internal_rpc, StoreError::Unavailable(_)));
        assert_eq!(
            tonic::Status::from(internal_rpc).code(),
            tonic::Code::Unavailable
        );

        // When run_rw_tx tightened tx_timeout to the RPC deadline (< RW_TRANSACTION_TIMEOUT),
        // Spanner timeout / DEADLINE_EXCEEDED maps to DeadlineExceeded even on slight clock skew.
        let tightened_local = map_spanner_err_with_tx_timeout(
            google_cloud_gax::error::Error::timeout("tightened RPC tx timeout"),
            true,
        );
        assert!(matches!(tightened_local, StoreError::DeadlineExceeded(_)));
        assert_eq!(
            tonic::Status::from(tightened_local).code(),
            tonic::Code::DeadlineExceeded
        );

        let tightened_rpc =
            map_spanner_err_with_tx_timeout(service_error(RpcCode::DeadlineExceeded), true);
        assert!(matches!(tightened_rpc, StoreError::DeadlineExceeded(_)));
        assert_eq!(
            tonic::Status::from(tightened_rpc).code(),
            tonic::Code::DeadlineExceeded
        );
    })
    .await;

    // Once the client RPC deadline has actually expired, both local and server timeouts map to
    // DeadlineExceeded even without an explicit tightened tx timeout flag.
    let expired_dl = std::time::Instant::now()
        .checked_sub(Duration::from_millis(10))
        .unwrap_or_else(std::time::Instant::now);
    crate::resilience::with_rpc_deadline(Some(expired_dl), async {
        let local_err = map_spanner_err(google_cloud_gax::error::Error::timeout(
            "local attempt timeout",
        ));
        assert!(matches!(local_err, StoreError::DeadlineExceeded(_)));
        assert_eq!(
            tonic::Status::from(local_err).code(),
            tonic::Code::DeadlineExceeded
        );

        let rpc_err = map_spanner_err(service_error(RpcCode::DeadlineExceeded));
        assert!(matches!(rpc_err, StoreError::DeadlineExceeded(_)));
        assert_eq!(
            tonic::Status::from(rpc_err).code(),
            tonic::Code::DeadlineExceeded
        );
    })
    .await;
}

#[test]
fn effective_rw_tx_timeout_clamps_to_rpc_deadline_and_fails_fast_when_expired() {
    assert_eq!(
        effective_rw_tx_timeout(None).unwrap(),
        RW_TRANSACTION_TIMEOUT
    );
    assert_eq!(
        effective_rw_tx_timeout(Some(Duration::from_secs(60))).unwrap(),
        RW_TRANSACTION_TIMEOUT
    );
    assert_eq!(
        effective_rw_tx_timeout(Some(Duration::from_millis(250))).unwrap(),
        Duration::from_millis(250)
    );
    assert!(matches!(
        effective_rw_tx_timeout(Some(Duration::ZERO)),
        Err(StoreError::DeadlineExceeded(_))
    ));
}

#[test]
fn finished_admin_op_surfaces_operation_errors() {
    assert!(finished_admin_op(false, None).is_none());
    assert!(matches!(finished_admin_op(true, None), Some(Ok(()))));

    let failed = RpcStatus::default()
        .set_code(RpcCode::FailedPrecondition)
        .set_message("Duplicate name in schema: Commits.");
    let outcome = finished_admin_op(true, Some(failed)).expect("finished operation");
    let err = outcome.expect_err("DDL failure must not report success");
    assert!(
        err.to_string().contains("Duplicate name in schema"),
        "{err}"
    );

    assert!(check_emulator_lro_json("HTTP/1.0 200 OK\r\n\r\n{\"done\":true}").is_ok());
    assert!(check_emulator_lro_json("HTTP/1.0 200 OK\n\n{\"done\":true}").is_ok());
    let emu_failed =
        "HTTP/1.0 200 OK\r\n\r\n{\"done\":true,\"error\":{\"code\":9,\"message\":\"bad ddl\"}}";
    assert!(check_emulator_lro_json(emu_failed).is_err());
    assert!(
        check_emulator_lro_json("HTTP/1.0 200 OK\r\n\r\n{\"done\":false}").is_err(),
        "incomplete LRO must fail"
    );
    assert!(
        check_emulator_lro_json("HTTP/1.0 200 OK\r\n\r\n{}").is_err(),
        "missing done:true must fail"
    );
    assert!(
        check_emulator_lro_json("HTTP/1.0 200 OK\r\n\r\nnot json").is_err(),
        "non-JSON body must fail"
    );
    assert!(
        check_emulator_lro_json("HTTP/1.0 200 OK\r\n\r\n").is_err(),
        "empty body must fail"
    );
}

#[test]
fn parse_ddl_statements_strips_comments_and_parses_schema() {
    let stmts = parse_ddl_statements(
        "-- leading comment\nCREATE TABLE A(Id INT64) PRIMARY KEY(Id);\n\n  -- inline comment\nCREATE TABLE B(Id INT64) PRIMARY KEY(Id);\n  ;\n",
    );
    assert_eq!(
        stmts,
        vec![
            "CREATE TABLE A(Id INT64) PRIMARY KEY(Id)",
            "CREATE TABLE B(Id INT64) PRIMARY KEY(Id)",
        ]
    );

    let schema_stmts = parse_ddl_statements(SPANNER_SCHEMA);
    assert!(!schema_stmts.is_empty());
    assert!(
        schema_stmts
            .iter()
            .any(|s| s.contains("CREATE TABLE IF NOT EXISTS Commits")
                && s.contains("ChangeId BYTES(64) NOT NULL")
                && s.contains("InsertedAtShard INT64 NOT NULL")),
        "Commits table must declare ChangeId BYTES(64) NOT NULL and InsertedAtShard INT64 NOT NULL"
    );
    assert!(
        !schema_stmts.iter().any(|s| s.contains("CommitsByChangeId")),
        "CommitsByChangeId project-wide secondary index must not exist in spanner_schema.sql"
    );
    assert!(
        schema_stmts.iter().any(
            |s| s.contains("CREATE INDEX IF NOT EXISTS CommitsByInsertedAt")
                && s.contains("Commits(ProjectId, InsertedAtShard, InsertedAt, CommitId)")
        ),
        "CommitsByInsertedAt must place InsertedAtShard ahead of InsertedAt and list CommitId"
    );
    assert!(
        schema_stmts
            .iter()
            .any(|s| s.contains("CREATE TABLE IF NOT EXISTS Operations")
                && s.contains("Published BOOL")),
        "Operations table must declare nullable Published BOOL"
    );
    // Selective interleaving: only TreeEntries (in Trees) and Workspaces (in Repositories)
    // are interleaved; unbounded object/history tables and secondary indexes remain top-level.
    let interleaved: Vec<&str> = schema_stmts
        .iter()
        .filter(|s| s.contains("INTERLEAVE"))
        .map(String::as_str)
        .collect();
    assert_eq!(
        interleaved.len(),
        2,
        "expected exactly 2 interleaved DDL statements (TreeEntries, Workspaces), got: {interleaved:#?}"
    );
    assert!(
        interleaved
            .iter()
            .any(|s| s.contains("CREATE TABLE IF NOT EXISTS TreeEntries")
                && s.contains("INTERLEAVE IN PARENT Trees")),
        "TreeEntries must interleave in Trees"
    );
    assert!(
        interleaved
            .iter()
            .any(|s| s.contains("CREATE TABLE IF NOT EXISTS Workspaces")
                && s.contains("INTERLEAVE IN PARENT Repositories")),
        "Workspaces must interleave in Repositories"
    );
}

#[test]
fn split_database_resource_validates_paths() {
    assert_eq!(
        split_database_resource("projects/p1/instances/i1/databases/d1").unwrap(),
        ("projects/p1/instances/i1", "d1")
    );
    assert_eq!(
        split_database_resource("projects/my-proj_1/instances/inst-2/databases/db_3").unwrap(),
        ("projects/my-proj_1/instances/inst-2", "db_3")
    );
    for bad in [
        "",
        "projects/p1/instances/i1",
        "projects/p1/instances/i1/databases/",
        "projects/p1/instances/i1/databases/d1/",
        "/projects/p1/instances/i1/databases/d1",
        "projects/p1/instances/i1/databases/d1/extra",
        "projects//instances/i1/databases/d1",
        "projects/p1/instances//databases/d1",
        "bad/p1/instances/i1/databases/d1",
        "projects/p1/databases/d1",
        "projects/../instances/i1/databases/d1",
        "projects/p1/instances/../databases/d1",
        "projects/p1/instances/i1/databases/..",
        "projects/p1/instances/i1/databases/d1?alt=json",
        "projects/p1/instances/i1/databases/d1#frag",
        "projects/p1?x=1/instances/i1/databases/d1",
        "projects/p1/instances/i1#frag/databases/d1",
        "projects/p1/instances/i1/databases/`d1`",
        "projects/p1/instances/i1/databases/d 1",
        "projects/p1/instances/i1/databases/d\n1",
    ] {
        assert!(
            matches!(
                split_database_resource(bad),
                Err(StoreError::InvalidArgument(_))
            ),
            "expected InvalidArgument for {bad:?}"
        );
    }
}

#[test]
fn normalize_endpoint_respects_tls_default_and_strips_trailing_slashes() {
    // Explicit emulator mode (`default_https = false`) uses http:// for schemeless hosts.
    assert_eq!(
        normalize_endpoint("127.0.0.1:9010", false).unwrap(),
        "http://127.0.0.1:9010"
    );
    assert_eq!(
        normalize_endpoint("  127.0.0.1:9010/// ", false).unwrap(),
        "http://127.0.0.1:9010"
    );
    assert_eq!(
        normalize_endpoint("http://localhost:9020/", false).unwrap(),
        "http://localhost:9020"
    );

    // TLS / Omni / production mode (`default_https = true`) never downgrades schemeless
    // endpoints to plaintext http://.
    assert_eq!(
        normalize_endpoint("spanner-omni.internal:443", true).unwrap(),
        "https://spanner-omni.internal:443"
    );
    assert_eq!(
        normalize_endpoint("  spanner.googleapis.com/// ", true).unwrap(),
        "https://spanner.googleapis.com"
    );
    assert_eq!(
        normalize_endpoint("https://spanner.googleapis.com///", true).unwrap(),
        "https://spanner.googleapis.com"
    );

    // Empty or unsupported schemes fail with InvalidArgument.
    for bad in ["", "   ", "///", "ftp://spanner.example:443"] {
        assert!(
            matches!(
                normalize_endpoint(bad, true),
                Err(StoreError::InvalidArgument(_))
            ),
            "expected InvalidArgument for {bad:?}"
        );
    }
}

#[test]
fn emulator_rest_derivation_and_admin_gating() {
    // Trailing slash on :9010 must still rewrite to :9020.
    assert_eq!(
        derive_emulator_rest_endpoint("http://127.0.0.1:9010/").unwrap(),
        "http://127.0.0.1:9020"
    );
    assert_eq!(
        derive_emulator_rest_endpoint("127.0.0.1:9010///").unwrap(),
        "http://127.0.0.1:9020"
    );
    assert_eq!(
        derive_emulator_rest_endpoint("http://127.0.0.1:9025/").unwrap(),
        "http://127.0.0.1:9025"
    );

    let base_cfg = SpannerConnectConfig {
        database: "projects/p1/instances/i1/databases/d1".to_string(),
        ..Default::default()
    };

    // Non-emulator plaintext http:// admin_endpoint is rejected instead of invoking
    // unauthenticated emulator HTTP/1.0 admin requests.
    let mut http_admin_cfg = base_cfg.clone();
    http_admin_cfg.admin_endpoint = Some("http://internal-admin:8080".to_string());
    assert!(matches!(
        resolve_admin_endpoint(&http_admin_cfg),
        Err(StoreError::InvalidArgument(_))
    ));

    // Explicit `config.emulator = true` enables EmulatorHttp10 via explicit admin_endpoint.
    let mut explicit_emu_cfg = base_cfg.clone();
    explicit_emu_cfg.emulator = true;
    explicit_emu_cfg.admin_endpoint = Some("http://127.0.0.1:19020/".to_string());
    assert_eq!(
        resolve_admin_endpoint(&explicit_emu_cfg).unwrap(),
        AdminEndpointTarget::EmulatorHttp10 {
            host_port: "127.0.0.1:19020".to_string()
        }
    );

    // `config.emulator = true` with `config.endpoint` and `admin_endpoint = None` derives
    // the REST admin port (`:9020`) from `config.endpoint`.
    let mut endpoint_fallback_cfg = base_cfg.clone();
    endpoint_fallback_cfg.emulator = true;
    endpoint_fallback_cfg.endpoint = Some("127.0.0.1:9010/".to_string());
    assert_eq!(
        resolve_admin_endpoint(&endpoint_fallback_cfg).unwrap(),
        AdminEndpointTarget::EmulatorHttp10 {
            host_port: "127.0.0.1:9020".to_string()
        }
    );

    // `config.emulator = true` with an https:// endpoint is rejected for emulator REST derivation.
    let mut https_emu_ep_cfg = base_cfg.clone();
    https_emu_ep_cfg.emulator = true;
    https_emu_ep_cfg.endpoint = Some("https://spanner.example:9010".to_string());
    assert!(matches!(
        resolve_admin_endpoint(&https_emu_ep_cfg),
        Err(StoreError::InvalidArgument(_))
    ));

    // `config.emulator = true` without any admin or endpoint must fail closed instead of
    // falling open to production Cloud Spanner DatabaseAdmin.
    let mut empty_emu_cfg = base_cfg.clone();
    empty_emu_cfg.emulator = true;
    assert!(matches!(
        resolve_admin_endpoint(&empty_emu_cfg),
        Err(StoreError::InvalidArgument(_))
    ));
    empty_emu_cfg.endpoint = Some("   ".to_string());
    empty_emu_cfg.admin_endpoint = Some("   ".to_string());
    assert!(matches!(
        resolve_admin_endpoint(&empty_emu_cfg),
        Err(StoreError::InvalidArgument(_))
    ));

    // Non-emulator without an admin endpoint still uses default managed DatabaseAdmin.
    assert_eq!(
        resolve_admin_endpoint(&base_cfg).unwrap(),
        AdminEndpointTarget::DatabaseAdmin { endpoint: None }
    );

    // Omni / TLS mode still rejects plaintext http:// even when `config.emulator = true`.
    let mut omni_explicit_emu_cfg = explicit_emu_cfg;
    omni_explicit_emu_cfg.omni = true;
    assert!(matches!(
        resolve_admin_endpoint(&omni_explicit_emu_cfg),
        Err(StoreError::InvalidArgument(_))
    ));

    // Non-emulator schemeless admin_endpoint defaults to https:// on DatabaseAdmin.
    let mut https_admin_cfg = base_cfg;
    https_admin_cfg.admin_endpoint = Some("spanner-admin.internal:443/".to_string());
    assert_eq!(
        resolve_admin_endpoint(&https_admin_cfg).unwrap(),
        AdminEndpointTarget::DatabaseAdmin {
            endpoint: Some("https://spanner-admin.internal:443".to_string())
        }
    );
}

#[test]
fn data_endpoint_resolution_and_plaintext_gating() {
    let base_cfg = SpannerConnectConfig {
        database: "projects/p1/instances/i1/databases/d1".to_string(),
        ..Default::default()
    };

    // Omitted or blank endpoint returns None.
    assert_eq!(resolve_data_endpoint(&base_cfg).unwrap(), None);
    let mut blank_cfg = base_cfg.clone();
    blank_cfg.endpoint = Some("   ".to_string());
    assert_eq!(resolve_data_endpoint(&blank_cfg).unwrap(), None);

    // Explicit emulator flag without an endpoint fails closed instead of connecting to
    // production Cloud Spanner.
    let mut empty_emu_cfg = base_cfg.clone();
    empty_emu_cfg.emulator = true;
    assert!(matches!(
        resolve_data_endpoint(&empty_emu_cfg),
        Err(StoreError::InvalidArgument(_))
    ));
    empty_emu_cfg.endpoint = Some("   ".to_string());
    assert!(matches!(
        resolve_data_endpoint(&empty_emu_cfg),
        Err(StoreError::InvalidArgument(_))
    ));

    // Explicit emulator flag permits schemeless and http:// endpoints.
    let mut emu_cfg = base_cfg.clone();
    emu_cfg.emulator = true;
    emu_cfg.endpoint = Some("127.0.0.1:9010/".to_string());
    assert_eq!(
        resolve_data_endpoint(&emu_cfg).unwrap(),
        Some("http://127.0.0.1:9010".to_string())
    );
    emu_cfg.endpoint = Some("http://127.0.0.1:9010/".to_string());
    assert_eq!(
        resolve_data_endpoint(&emu_cfg).unwrap(),
        Some("http://127.0.0.1:9010".to_string())
    );

    // Non-emulator plaintext http:// endpoint is rejected (ambient env is not consulted).
    let mut http_cfg = base_cfg.clone();
    http_cfg.endpoint = Some("http://127.0.0.1:9010/".to_string());
    assert!(matches!(
        resolve_data_endpoint(&http_cfg),
        Err(StoreError::InvalidArgument(_))
    ));

    // Spanner Omni rejects plaintext http:// even when `config.emulator = true`.
    let mut omni_http_cfg = http_cfg.clone();
    omni_http_cfg.omni = true;
    assert!(matches!(
        resolve_data_endpoint(&omni_http_cfg),
        Err(StoreError::InvalidArgument(_))
    ));
    omni_http_cfg.emulator = true;
    assert!(matches!(
        resolve_data_endpoint(&omni_http_cfg),
        Err(StoreError::InvalidArgument(_))
    ));

    // Custom TLS certs also reject plaintext http:// even when `config.omni` is false.
    let mut tls_http_cfg = http_cfg;
    tls_http_cfg.emulator = true;
    tls_http_cfg.omni_ca_cert = Some(std::path::PathBuf::from("/tmp/ca.pem"));
    assert!(matches!(
        resolve_data_endpoint(&tls_http_cfg),
        Err(StoreError::InvalidArgument(_))
    ));

    // Non-emulator and Omni schemeless endpoints default to https://.
    let mut prod_cfg = base_cfg.clone();
    prod_cfg.endpoint = Some("spanner.googleapis.com///".to_string());
    assert_eq!(
        resolve_data_endpoint(&prod_cfg).unwrap(),
        Some("https://spanner.googleapis.com".to_string())
    );
    let mut omni_cfg = base_cfg;
    omni_cfg.omni = true;
    omni_cfg.endpoint = Some("spanner-omni.internal:443/".to_string());
    assert_eq!(
        resolve_data_endpoint(&omni_cfg).unwrap(),
        Some("https://spanner-omni.internal:443".to_string())
    );
}

#[tokio::test]
async fn connect_rejects_emulator_without_endpoint_before_network() {
    let base_cfg = SpannerConnectConfig {
        database: "projects/p1/instances/i1/databases/d1".to_string(),
        emulator: true,
        ..Default::default()
    };

    assert!(matches!(
        SpannerMetadataStore::connect(&base_cfg).await,
        Err(StoreError::InvalidArgument(_))
    ));

    let mut auto_migrate_blank = base_cfg.clone();
    auto_migrate_blank.auto_migrate = true;
    auto_migrate_blank.endpoint = Some("   ".to_string());
    assert!(matches!(
        SpannerMetadataStore::connect(&auto_migrate_blank).await,
        Err(StoreError::InvalidArgument(_))
    ));

    // With emulator + auto_migrate and an https:// endpoint (invalid for REST derivation)
    // and no explicit admin_endpoint, connect must fail before building a Spanner client.
    let mut bad_admin = base_cfg;
    bad_admin.auto_migrate = true;
    bad_admin.endpoint = Some("https://spanner.example:9010".to_string());
    assert!(matches!(
        SpannerMetadataStore::connect(&bad_admin).await,
        Err(StoreError::InvalidArgument(_))
    ));
}

#[test]
fn spanner_watermark_encode_decode_roundtrip_and_rejects_malformed() {
    let ts = "2026-11-27T07:00:00.123456789Z";
    let cid = vec![0xde; jj_server_common::COMMIT_ID_LENGTH];
    let encoded = encode_spanner_watermark(ts, &cid);
    assert_eq!(
        decode_spanner_watermark(&encoded).unwrap(),
        (ts.to_string(), cid)
    );

    let epoch = encode_spanner_watermark(EPOCH_RFC3339_NANOS, &[]);
    assert_eq!(
        decode_spanner_watermark(&epoch).unwrap(),
        (EPOCH_RFC3339_NANOS.to_string(), Vec::new())
    );

    // Whole-second, shorter-fractional, and leap-day UTC timestamps are valid.
    for valid_ts in [
        "2026-11-27T07:00:00Z",
        "2026-11-27T07:00:00.5Z",
        "2024-02-29T23:59:59.999999999Z",
        "2000-02-29T00:00:00Z",
    ] {
        let tok = encode_spanner_watermark(valid_ts, &[]);
        assert_eq!(
            decode_spanner_watermark(&tok).unwrap(),
            (valid_ts.to_string(), Vec::new())
        );
    }

    for bad in [
        vec![],
        vec![0, 1, 2],
        vec![0, 0, 0, 0],              // empty timestamp
        vec![0, 0, 0, 10, b'a', b'b'], // truncated length
        vec![0, 0, 0, 2, 0xff, 0xfe],  // invalid UTF-8
        encode_spanner_watermark("not-a-timestamp", &[]),
        encode_spanner_watermark("2026-11-27 07:00:00Z", &[]), // space instead of T
        encode_spanner_watermark("2026-11-27T07:00:00+00:00", &[]), // offset instead of Z
        encode_spanner_watermark("2026-11-27T07:00:00.Z", &[]), // empty fractional digits
        encode_spanner_watermark("2026-11-27T07:00:00.1234567890Z", &[]), // >9 frac digits
        encode_spanner_watermark("0000-01-01T00:00:00Z", &[]), // year 0000
        encode_spanner_watermark("2026-13-01T00:00:00Z", &[]), // month 13
        encode_spanner_watermark("2026-02-29T00:00:00Z", &[]), // non-leap year Feb 29
        encode_spanner_watermark("1900-02-29T00:00:00Z", &[]), // century non-leap Feb 29
        encode_spanner_watermark("2026-04-31T00:00:00Z", &[]), // Apr 31
        encode_spanner_watermark("2026-01-01T24:00:00Z", &[]), // hour 24
        encode_spanner_watermark("2026-01-01T00:60:00Z", &[]), // minute 60
        encode_spanner_watermark("2026-01-01T00:00:60Z", &[]), // leap second 60
        encode_spanner_watermark(ts, &[0xde, 0xad]),           // short after_id
        encode_spanner_watermark(ts, &[0xde; 19]),             // 19-byte after_id
        encode_spanner_watermark(ts, &[0xde; 21]),             // 21-byte after_id
    ] {
        assert!(
            matches!(
                decode_spanner_watermark(&bad),
                Err(StoreError::InvalidArgument(_))
            ),
            "expected InvalidArgument for {bad:?}"
        );
    }
}

#[test]
fn commit_inserted_at_shard_is_deterministic_in_range_and_balanced() {
    assert_eq!(COMMIT_INSERTED_AT_SHARDS, 16);
    assert_eq!(
        commit_inserted_at_shards(),
        (0..COMMIT_INSERTED_AT_SHARDS).collect::<Vec<i64>>()
    );

    let empty_shard = commit_inserted_at_shard(&[]);
    assert!((0..COMMIT_INSERTED_AT_SHARDS).contains(&empty_shard));
    assert_eq!(empty_shard, commit_inserted_at_shard(&[]));

    let sample = [0xab; jj_server_common::COMMIT_ID_LENGTH];
    let sample_shard = commit_inserted_at_shard(&sample);
    assert!((0..COMMIT_INSERTED_AT_SHARDS).contains(&sample_shard));
    assert_eq!(sample_shard, commit_inserted_at_shard(&sample));

    // 1,600 synthetic IDs sharing the first 16 bytes (varying only in trailing 4 bytes)
    // must hit every shard evenly.
    let mut counts = [0usize; COMMIT_INSERTED_AT_SHARDS as usize];
    for idx in 0u32..1_600 {
        let mut id = [0u8; jj_server_common::COMMIT_ID_LENGTH];
        id[16..20].copy_from_slice(&idx.to_be_bytes());
        let shard = commit_inserted_at_shard(&id);
        assert!((0..COMMIT_INSERTED_AT_SHARDS).contains(&shard));
        counts[shard as usize] += 1;
    }
    for (shard, &count) in counts.iter().enumerate() {
        assert!(
            (50..=160).contains(&count),
            "shard {shard} received imbalanced count {count} out of 1,600: {counts:?}"
        );
    }

    // Upper-nibble-only variations also spread across multiple shards.
    let upper_shards: HashSet<i64> = (0u8..16)
        .map(|n| commit_inserted_at_shard(&[n << 4; jj_server_common::COMMIT_ID_LENGTH]))
        .collect();
    assert!(
        upper_shards.len() >= 6,
        "expected upper-nibble variations to span multiple shards, got {upper_shards:?}"
    );
}

#[test]
fn validate_existing_spanner_ddl_accepts_current_and_rejects_pre_split_poc() {
    // Empty database and current schema pass.
    validate_existing_spanner_ddl(&[]).unwrap();
    let current_stmts = parse_ddl_statements(SPANNER_SCHEMA);
    validate_existing_spanner_ddl(&current_stmts).unwrap();

    // Spanner-normalized DDL (without IF NOT EXISTS, with backticks and ASC) also passes.
    let normalized = [
        "CREATE TABLE `Projects` (ProjectId STRING(128) NOT NULL, Name STRING(256)) PRIMARY KEY(ProjectId)".to_string(),
        "CREATE TABLE Commits (ProjectId STRING(128) NOT NULL, CommitId BYTES(64) NOT NULL, ChangeId BYTES(64) NOT NULL, Generation INT64 NOT NULL, ProtoBytes BYTES(MAX) NOT NULL, InsertedAtShard INT64 NOT NULL, InsertedAt TIMESTAMP OPTIONS (allow_commit_timestamp=true)) PRIMARY KEY(ProjectId, CommitId)".to_string(),
        "CREATE INDEX `CommitsByInsertedAt` ON `Commits`(`ProjectId` ASC, `InsertedAtShard` ASC, `InsertedAt` ASC, `CommitId` ASC)".to_string(),
        "CREATE TABLE Trees (ProjectId STRING(128) NOT NULL, TreeId BYTES(64) NOT NULL, Ready BOOL NOT NULL) PRIMARY KEY(ProjectId, TreeId)".to_string(),
        "CREATE TABLE `Operations` (`RepoId` STRING(128) NOT NULL, `OperationId` BYTES(64) NOT NULL, `ProtoBytes` BYTES(MAX) NOT NULL, `Published` BOOL) PRIMARY KEY(`RepoId`, `OperationId`)".to_string(),
        "CREATE TABLE `Workspaces` (`RepoId` STRING(128) NOT NULL, `WorkspaceName` STRING(256) NOT NULL, `User` STRING(256) NOT NULL, CommitId BYTES(64) NOT NULL, OperationId BYTES(64) NOT NULL, TreeId BYTES(64) NOT NULL, TreeIds ARRAY<BYTES(64)> NOT NULL, ConflictLabels ARRAY<STRING(MAX)> NOT NULL, SparsePatterns ARRAY<STRING(MAX)> NOT NULL) PRIMARY KEY(`RepoId`, `WorkspaceName`), INTERLEAVE IN PARENT `Repositories` ON DELETE CASCADE".to_string(),
    ];
    validate_existing_spanner_ddl(&normalized).unwrap();

    // Pre-split PoC and incompatible schemas must fail fast.
    let ws_cols = "RepoId STRING(128) NOT NULL, WorkspaceName STRING(256) NOT NULL, User STRING(256) NOT NULL, CommitId BYTES(64) NOT NULL, OperationId BYTES(64) NOT NULL, TreeId BYTES(64) NOT NULL, TreeIds ARRAY<BYTES(64)> NOT NULL, ConflictLabels ARRAY<STRING(MAX)> NOT NULL, SparsePatterns ARRAY<STRING(MAX)> NOT NULL";
    let legacy_cases: Vec<(&str, &str, Vec<String>)> = vec![
        (
            "legacy repos table",
            "legacy 'repos'",
            vec![
                "CREATE TABLE repos (repo_id STRING(MAX) NOT NULL, project_id STRING(MAX) NOT NULL) PRIMARY KEY(repo_id)".to_string(),
            ],
        ),
        (
            "legacy commits without ProtoBytes/Generation",
            "lacks",
            vec![
                "CREATE TABLE commits (project_id STRING(MAX) NOT NULL, commit_id BYTES(MAX) NOT NULL, data BYTES(MAX) NOT NULL) PRIMARY KEY(project_id, commit_id)".to_string(),
            ],
        ),
        (
            "commits missing InsertedAtShard",
            "'insertedatshard'",
            vec![
                "CREATE TABLE Commits (ProjectId STRING(128) NOT NULL, CommitId BYTES(64) NOT NULL, ChangeId BYTES(64) NOT NULL, Generation INT64 NOT NULL, ProtoBytes BYTES(MAX) NOT NULL, InsertedAt TIMESTAMP OPTIONS (allow_commit_timestamp=true)) PRIMARY KEY(ProjectId, CommitId)".to_string(),
            ],
        ),
        (
            "legacy trees without Ready",
            "lacks",
            vec![
                "CREATE TABLE trees (project_id STRING(MAX) NOT NULL, tree_id BYTES(MAX) NOT NULL, data BYTES(MAX) NOT NULL) PRIMARY KEY(project_id, tree_id)".to_string(),
            ],
        ),
        (
            "legacy operations without ProtoBytes",
            "lacks",
            vec![
                "CREATE TABLE operations (repo_id STRING(MAX) NOT NULL, op_id BYTES(MAX) NOT NULL, data BYTES(MAX) NOT NULL) PRIMARY KEY(repo_id, op_id)".to_string(),
            ],
        ),
        (
            "Operations missing Published",
            "'published'",
            vec![
                "CREATE TABLE Operations (RepoId STRING(128) NOT NULL, OperationId BYTES(64) NOT NULL, ProtoBytes BYTES(MAX) NOT NULL) PRIMARY KEY(RepoId, OperationId)".to_string(),
            ],
        ),
        (
            "legacy pre-split PoC lowercase workspaces",
            "lacks",
            vec![
                "CREATE TABLE workspaces (repo_id STRING(MAX) NOT NULL, user STRING(MAX) NOT NULL, workspace_name STRING(MAX) NOT NULL) PRIMARY KEY(repo_id, user, workspace_name)".to_string(),
            ],
        ),
        (
            "Workspaces missing TreeIds",
            "'treeids'",
            vec![
                "CREATE TABLE Workspaces (RepoId STRING(128) NOT NULL, WorkspaceName STRING(256) NOT NULL, User STRING(256) NOT NULL, CommitId BYTES(64) NOT NULL, OperationId BYTES(64) NOT NULL, TreeId BYTES(64) NOT NULL, ConflictLabels ARRAY<STRING(MAX)> NOT NULL, SparsePatterns ARRAY<STRING(MAX)> NOT NULL) PRIMARY KEY(RepoId, WorkspaceName), INTERLEAVE IN PARENT Repositories ON DELETE CASCADE".to_string(),
            ],
        ),
        (
            "Workspaces missing ConflictLabels",
            "'conflictlabels'",
            vec![
                "CREATE TABLE Workspaces (RepoId STRING(128) NOT NULL, WorkspaceName STRING(256) NOT NULL, User STRING(256) NOT NULL, CommitId BYTES(64) NOT NULL, OperationId BYTES(64) NOT NULL, TreeId BYTES(64) NOT NULL, TreeIds ARRAY<BYTES(64)> NOT NULL, SparsePatterns ARRAY<STRING(MAX)> NOT NULL) PRIMARY KEY(RepoId, WorkspaceName), INTERLEAVE IN PARENT Repositories ON DELETE CASCADE".to_string(),
            ],
        ),
        (
            "Workspaces missing SparsePatterns",
            "'sparsepatterns'",
            vec![
                "CREATE TABLE Workspaces (RepoId STRING(128) NOT NULL, WorkspaceName STRING(256) NOT NULL, User STRING(256) NOT NULL, CommitId BYTES(64) NOT NULL, OperationId BYTES(64) NOT NULL, TreeId BYTES(64) NOT NULL, TreeIds ARRAY<BYTES(64)> NOT NULL, ConflictLabels ARRAY<STRING(MAX)> NOT NULL) PRIMARY KEY(RepoId, WorkspaceName), INTERLEAVE IN PARENT Repositories ON DELETE CASCADE".to_string(),
            ],
        ),
        (
            "stale Workspaces with User embedded in PK",
            "PRIMARY KEY(RepoId, WorkspaceName)",
            vec![format!(
                "CREATE TABLE Workspaces ({ws_cols}) PRIMARY KEY(RepoId, User, WorkspaceName), INTERLEAVE IN PARENT Repositories ON DELETE CASCADE"
            )],
        ),
        (
            "Workspaces missing PRIMARY KEY clause",
            "PRIMARY KEY(RepoId, WorkspaceName)",
            vec![format!("CREATE TABLE Workspaces ({ws_cols})")],
        ),
        (
            "Workspaces with empty PRIMARY KEY()",
            "PRIMARY KEY(RepoId, WorkspaceName)",
            vec![format!("CREATE TABLE Workspaces ({ws_cols}) PRIMARY KEY()")],
        ),
        (
            "Workspaces with OPTIONS tail instead of PRIMARY KEY",
            "PRIMARY KEY(RepoId, WorkspaceName)",
            vec![format!(
                "CREATE TABLE Workspaces ({ws_cols}) OPTIONS(RepoId, WorkspaceName)"
            )],
        ),
        (
            "Workspaces with malformed PRIMARY KEY followed by OPTIONS parens",
            "PRIMARY KEY(RepoId, WorkspaceName)",
            vec![format!(
                "CREATE TABLE Workspaces ({ws_cols}) PRIMARY KEY OPTIONS(RepoId, WorkspaceName)"
            )],
        ),
        (
            "Workspaces view instead of table",
            "BASE TABLE",
            vec![
                "CREATE VIEW Workspaces SQL SECURITY INVOKER AS SELECT 'r' AS RepoId".to_string(),
            ],
        ),
    ];
    for (label, expected_msg, stmts) in legacy_cases {
        let err = validate_existing_spanner_ddl(&stmts).unwrap_err();
        assert!(
            matches!(err, StoreError::InvalidArgument(_)),
            "{label}: expected InvalidArgument, got {err:?}"
        );
        let msg = err.to_string();
        assert!(
            msg.contains(expected_msg),
            "{label}: expected error containing {expected_msg:?}, got {msg:?}"
        );
    }

    // Emulator GET /ddl JSON parser handles empty object and statements list.
    assert!(
        parse_emulator_ddl_statements("HTTP/1.0 200 OK\r\n\r\n{}")
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        parse_emulator_ddl_statements(
            "HTTP/1.0 200 OK\r\n\r\n{\"statements\":[\"CREATE TABLE A (Id INT64) PRIMARY KEY(Id)\"]}"
        )
        .unwrap(),
        vec!["CREATE TABLE A (Id INT64) PRIMARY KEY(Id)".to_string()]
    );
}
#[test]
fn validate_existing_spanner_ddl_rejects_nullable_workspaces_columns() {
    let ws_col_defs = [
        ("RepoId", "STRING(128)"),
        ("WorkspaceName", "STRING(256)"),
        ("User", "STRING(256)"),
        ("CommitId", "BYTES(64)"),
        ("OperationId", "BYTES(64)"),
        ("TreeId", "BYTES(64)"),
        ("TreeIds", "ARRAY<BYTES(64)>"),
        ("ConflictLabels", "ARRAY<STRING(MAX)>"),
        ("SparsePatterns", "ARRAY<STRING(MAX)>"),
    ];

    let build_ws_ddl = |override_col: Option<(&str, &str)>| -> Vec<String> {
        let defs: Vec<String> = ws_col_defs
            .iter()
            .map(|(name, ty)| match override_col {
                Some((target, custom_suffix)) if *name == target => {
                    format!("{name} {ty}{custom_suffix}")
                }
                _ => format!("{name} {ty} NOT NULL"),
            })
            .collect();
        vec![format!(
            "CREATE TABLE Workspaces ({}) PRIMARY KEY(RepoId, WorkspaceName)",
            defs.join(", ")
        )]
    };

    // Baseline all-NOT-NULL table and tricky valid NOT NULL forms pass.
    validate_existing_spanner_ddl(&build_ws_ddl(None)).unwrap();
    validate_existing_spanner_ddl(&build_ws_ddl(Some(("User", " not /* inline */ null")))).unwrap();
    validate_existing_spanner_ddl(&build_ws_ddl(Some(("TreeIds", " NOT\n  NULL")))).unwrap();

    // Making any of the 9 required columns nullable must be rejected.
    for (col_name, _) in ws_col_defs {
        let err = validate_existing_spanner_ddl(&build_ws_ddl(Some((col_name, "")))).unwrap_err();
        assert!(
            matches!(err, StoreError::InvalidArgument(_)),
            "nullable {col_name}: expected InvalidArgument, got {err:?}"
        );
        let msg = err.to_string();
        assert!(
            msg.contains(col_name) && msg.contains("NOT NULL"),
            "nullable {col_name}: expected column name and NOT NULL in error, got {msg:?}"
        );
    }

    // String literals, comments, and parenthesized expressions mentioning NOT NULL must not
    // masquerade as a top-level column NOT NULL constraint.
    let decoy_suffixes = [
        ("default string literal", " DEFAULT ('NOT NULL')"),
        ("triple-quoted string literal", " DEFAULT ('''NOT NULL''')"),
        ("line comment", " -- NOT NULL\n"),
        ("hash comment", " # NOT NULL\n"),
        ("block comment", " /* NOT NULL */"),
        (
            "generated expression IS NOT NULL",
            " AS (IF(RepoId IS NOT NULL, 'a', 'b')) STORED",
        ),
        ("options string", " OPTIONS (description = 'NOT NULL')"),
    ];
    for (label, suffix) in decoy_suffixes {
        let err = validate_existing_spanner_ddl(&build_ws_ddl(Some(("User", suffix)))).unwrap_err();
        assert!(
            matches!(err, StoreError::InvalidArgument(_)),
            "{label}: expected InvalidArgument, got {err:?}"
        );
        let msg = err.to_string();
        assert!(
            msg.contains("User") && msg.contains("NOT NULL"),
            "{label}: expected User NOT NULL error, got {msg:?}"
        );
    }
}

#[test]
fn validate_workspaces_information_schema_snapshot_checks_all_invariants() {
    let valid_rows = || -> Vec<(String, String, i64, String)> {
        let mut rows = vec![
            (
                "table".to_string(),
                "BASE TABLE".to_string(),
                0,
                String::new(),
            ),
            (
                "pk".to_string(),
                "WorkspaceName".to_string(),
                2,
                String::new(),
            ),
            ("pk".to_string(), "RepoId".to_string(), 1, String::new()),
        ];
        for (idx, col) in SPANNER_WORKSPACES_REQUIRED_COLUMNS.iter().enumerate() {
            rows.push((
                "col".to_string(),
                (*col).to_string(),
                (idx + 1) as i64,
                "NO".to_string(),
            ));
        }
        rows
    };

    // Valid snapshot with unsorted PK ordinals passes.
    let valid = build_workspaces_schema_snapshot(valid_rows()).unwrap();
    assert_eq!(valid.pk_cols, vec!["RepoId", "WorkspaceName"]);
    validate_workspaces_schema_snapshot(&valid).unwrap();

    // Case-insensitive identifiers and lowercase "no" pass.
    let lower_rows: Vec<_> = valid_rows()
        .into_iter()
        .map(|(k, v, ord, nullable)| {
            (
                k,
                v.to_ascii_lowercase(),
                ord,
                nullable.to_ascii_lowercase(),
            )
        })
        .collect();
    let lower_snap = build_workspaces_schema_snapshot(lower_rows).unwrap();
    validate_workspaces_schema_snapshot(&lower_snap).unwrap();

    // Missing table (empty database) fails closed.
    let empty_snap = build_workspaces_schema_snapshot(std::iter::empty()).unwrap();
    let err = validate_workspaces_schema_snapshot(&empty_snap).unwrap_err();
    assert!(
        matches!(err, StoreError::InvalidArgument(_)) && err.to_string().contains("missing"),
        "empty snapshot: {err:?}"
    );

    // Inconsistent metadata (columns/PK without TABLES entry) fails closed.
    let inconsistent_rows: Vec<_> = valid_rows()
        .into_iter()
        .filter(|(k, _, _, _)| k != "table")
        .collect();
    let inconsistent_snap = build_workspaces_schema_snapshot(inconsistent_rows).unwrap();
    let err = validate_workspaces_schema_snapshot(&inconsistent_snap).unwrap_err();
    assert!(
        matches!(err, StoreError::InvalidArgument(_)) && err.to_string().contains("inconsistent"),
        "inconsistent snapshot: {err:?}"
    );

    // Duplicate table entries fail closed.
    let mut dup_rows = valid_rows();
    dup_rows.push((
        "table".to_string(),
        "BASE TABLE".to_string(),
        0,
        String::new(),
    ));
    let err = build_workspaces_schema_snapshot(dup_rows).unwrap_err();
    assert!(
        matches!(err, StoreError::InvalidArgument(_)) && err.to_string().contains("duplicate"),
        "duplicate table entries: {err:?}"
    );

    // Unexpected row kind returns Backend error.
    let err = build_workspaces_schema_snapshot(vec![(
        "weird".to_string(),
        "x".to_string(),
        0,
        String::new(),
    )])
    .unwrap_err();
    assert!(matches!(err, StoreError::Backend(_)), "{err:?}");

    // Non-BASE TABLE (VIEW) fails closed.
    let view_rows: Vec<_> = valid_rows()
        .into_iter()
        .map(|(k, v, ord, n)| {
            if k == "table" {
                (k, "VIEW".to_string(), ord, n)
            } else {
                (k, v, ord, n)
            }
        })
        .collect();
    let view_snap = build_workspaces_schema_snapshot(view_rows).unwrap();
    let err = validate_workspaces_schema_snapshot(&view_snap).unwrap_err();
    assert!(
        matches!(err, StoreError::InvalidArgument(_))
            && err.to_string().contains("VIEW")
            && err.to_string().contains("BASE TABLE"),
        "VIEW snapshot: {err:?}"
    );

    // Wrong primary keys fail closed.
    let bad_pks: &[&[&str]] = &[
        &[],
        &["RepoId"],
        &["WorkspaceName", "RepoId"],
        &["RepoId", "User", "WorkspaceName"],
        &["repo_id", "workspace_name"],
    ];
    for bad_pk in bad_pks {
        let mut rows: Vec<_> = valid_rows()
            .into_iter()
            .filter(|(k, _, _, _)| k != "pk")
            .collect();
        for (idx, col) in bad_pk.iter().enumerate() {
            rows.push((
                "pk".to_string(),
                (*col).to_string(),
                (idx + 1) as i64,
                String::new(),
            ));
        }
        let snap = build_workspaces_schema_snapshot(rows).unwrap();
        let err = validate_workspaces_schema_snapshot(&snap).unwrap_err();
        assert!(
            matches!(err, StoreError::InvalidArgument(_))
                && err
                    .to_string()
                    .contains("PRIMARY KEY(RepoId, WorkspaceName)"),
            "bad pk {bad_pk:?}: {err:?}"
        );
    }

    // Missing any required column fails closed naming the column.
    for &missing_col in SPANNER_WORKSPACES_REQUIRED_COLUMNS {
        let rows: Vec<_> = valid_rows()
            .into_iter()
            .filter(|(k, v, _, _)| !(k == "col" && v == missing_col))
            .collect();
        let snap = build_workspaces_schema_snapshot(rows).unwrap();
        let err = validate_workspaces_schema_snapshot(&snap).unwrap_err();
        assert!(
            matches!(err, StoreError::InvalidArgument(_)) && err.to_string().contains(missing_col),
            "missing {missing_col}: {err:?}"
        );
    }

    // Nullable ("YES" or "") for any required column fails closed naming the column and NOT NULL.
    for &nullable_col in SPANNER_WORKSPACES_REQUIRED_COLUMNS {
        for nullable_val in ["YES", ""] {
            let rows: Vec<_> = valid_rows()
                .into_iter()
                .map(|(k, v, ord, n)| {
                    if k == "col" && v == nullable_col {
                        (k, v, ord, nullable_val.to_string())
                    } else {
                        (k, v, ord, n)
                    }
                })
                .collect();
            let snap = build_workspaces_schema_snapshot(rows).unwrap();
            let err = validate_workspaces_schema_snapshot(&snap).unwrap_err();
            let msg = err.to_string();
            assert!(
                matches!(err, StoreError::InvalidArgument(_))
                    && msg.contains(nullable_col)
                    && msg.contains("NOT NULL"),
                "nullable {nullable_col}={nullable_val:?}: {err:?}"
            );
        }
    }
}

#[test]
fn plan_tree_entry_batches_enforces_name_length_entry_count_and_byte_ceiling() {
    let project_id = "proj-wide-tree";
    let tree_id = [0xaa; jj_server_common::TREE_ID_LENGTH];
    let make_entry = |name: String| TreeEntry {
        name,
        value: Some(TreeValue {
            value: Some(tree_value::Value::File(File {
                id: vec![0xbb; jj_server_common::FILE_ID_LENGTH],
                executable: false,
                copy_id: Vec::new(),
                size_bytes: Some(123),
            })),
        }),
    };

    // Exact 1,024-byte name is accepted; 1,025 bytes is rejected with InvalidArgument.
    let ok_1024 = make_entry("a".repeat(MAX_SPANNER_TREE_ENTRY_NAME_BYTES));
    assert_eq!(
        plan_tree_entry_batches(project_id, &tree_id, std::slice::from_ref(&ok_1024))
            .unwrap()
            .len(),
        1
    );
    let too_long = make_entry("a".repeat(MAX_SPANNER_TREE_ENTRY_NAME_BYTES + 1));
    assert!(matches!(
        plan_tree_entry_batches(project_id, &tree_id, &[ok_1024, too_long]),
        Err(StoreError::InvalidArgument(_))
    ));

    // Entry-count ceiling splits 4,001 tiny entries into 2 batches (4,000 + 1).
    let many_tiny: Vec<TreeEntry> = (0..(MAX_TREE_ENTRIES_PER_BATCH + 1))
        .map(|i| make_entry(format!("f{i:04}")))
        .collect();
    let count_batches = plan_tree_entry_batches(project_id, &tree_id, &many_tiny).unwrap();
    assert_eq!(count_batches.len(), 2);
    assert_eq!(count_batches[0].len(), MAX_TREE_ENTRIES_PER_BATCH);
    assert_eq!(count_batches[1].len(), 1);

    // Byte ceiling splits <= 4,000 long-name entries whose estimated mutation payload exceeds
    // 8 MiB into multiple batches, with every batch staying under both ceilings.
    let parent_overhead = estimate_tree_parent_mutation_bytes(project_id, &tree_id);
    let long_entries: Vec<TreeEntry> = (0..3_800usize)
        .map(|i| {
            let prefix = format!("{i:05}_");
            let pad_len = MAX_SPANNER_TREE_ENTRY_NAME_BYTES - prefix.len();
            make_entry(format!("{prefix}{}", "x".repeat(pad_len)))
        })
        .collect();
    let total_estimated: usize = long_entries
        .iter()
        .map(|e| estimate_tree_entry_mutation_bytes(project_id, &tree_id, e))
        .sum();
    assert!(
        total_estimated > MAX_TREE_MUTATION_BATCH_BYTES,
        "test fixture must exceed 8 MiB estimated mutation bytes (got {total_estimated})"
    );
    let byte_batches = plan_tree_entry_batches(project_id, &tree_id, &long_entries).unwrap();
    assert!(
        byte_batches.len() >= 2,
        "<= 4,000 entries exceeding 8 MiB must split across multiple batches"
    );
    let mut total_reconstructed = 0usize;
    for batch in &byte_batches {
        assert!(!batch.is_empty() && batch.len() <= MAX_TREE_ENTRIES_PER_BATCH);
        let batch_bytes: usize = batch
            .iter()
            .map(|e| estimate_tree_entry_mutation_bytes(project_id, &tree_id, e))
            .sum();
        assert!(
            batch_bytes + parent_overhead <= MAX_TREE_MUTATION_BATCH_BYTES,
            "batch of {} entries exceeded 8 MiB ceiling: {}",
            batch.len(),
            batch_bytes + parent_overhead
        );
        total_reconstructed += batch.len();
    }
    assert_eq!(total_reconstructed, long_entries.len());
}

#[tokio::test]
async fn spanner_metadata_store_contract_suite_emulator() {
    let Ok(emulator_host) = std::env::var("SPANNER_EMULATOR_HOST") else {
        return;
    };
    if emulator_host.trim().is_empty() {
        return;
    }
    let emulator_rest = std::env::var("SPANNER_EMULATOR_REST_HOST")
        .ok()
        .filter(|s| !s.trim().is_empty());
    let db_suffix = uuid::Uuid::new_v4().simple().to_string();
    let database = format!(
        "projects/test-project/instances/test-instance/databases/contract_{}",
        &db_suffix[..12]
    );
    let cfg = SpannerConnectConfig {
        database,
        endpoint: Some(emulator_host),
        admin_endpoint: emulator_rest,
        auto_migrate: true,
        emulator: true,
        ..Default::default()
    };
    let store = Arc::new(SpannerMetadataStore::connect(&cfg).await.unwrap());
    crate::store::tests::run_metadata_store_contract_tests(store).await;
}

#[tokio::test]
async fn spanner_large_tree_staging_recovery_and_first_writer_wins_emulator() {
    let Ok(emulator_host) = std::env::var("SPANNER_EMULATOR_HOST") else {
        return;
    };
    if emulator_host.trim().is_empty() {
        return;
    }
    let emulator_rest = std::env::var("SPANNER_EMULATOR_REST_HOST")
        .ok()
        .filter(|s| !s.trim().is_empty());
    let db_suffix = uuid::Uuid::new_v4().simple().to_string();
    let database = format!(
        "projects/test-project/instances/test-instance/databases/wide_tree_{}",
        &db_suffix[..12]
    );
    let cfg = SpannerConnectConfig {
        database,
        endpoint: Some(emulator_host),
        admin_endpoint: emulator_rest,
        auto_migrate: true,
        emulator: true,
        ..Default::default()
    };
    let store = SpannerMetadataStore::connect(&cfg).await.unwrap();
    let project_id = "proj-wide-live";
    store.register_project(project_id, None).await.unwrap();

    let make_entries = |count: usize, fill: u8, size: u64| -> Vec<TreeEntry> {
        (0..count)
            .map(|i| TreeEntry {
                name: format!("entry-{i:05}"),
                value: Some(TreeValue {
                    value: Some(tree_value::Value::File(File {
                        id: vec![fill; jj_server_common::FILE_ID_LENGTH],
                        executable: false,
                        copy_id: Vec::new(),
                        size_bytes: Some(size),
                    })),
                }),
            })
            .collect()
    };

    // 1. Wide tree (>4,000 entries) stages across multiple batches, flips Ready=TRUE, and
    // rejects subsequent overwrite attempts (both wide and small) with first-writer-wins.
    let wide_tree_id = vec![0xaa; jj_server_common::TREE_ID_LENGTH];
    let original_entries = make_entries(MAX_TREE_ENTRIES_PER_BATCH + 100, 0x11, 10);
    store
        .put_tree(project_id, &wide_tree_id, &original_entries)
        .await
        .unwrap();
    assert_eq!(
        store
            .get_tree(project_id, &wide_tree_id)
            .await
            .unwrap()
            .as_ref()
            .map(Vec::len),
        Some(original_entries.len())
    );

    let alt_wide = make_entries(MAX_TREE_ENTRIES_PER_BATCH + 100, 0xee, 999);
    store
        .put_tree(project_id, &wide_tree_id, &alt_wide)
        .await
        .unwrap();
    let alt_small = vec![TreeEntry {
        name: "injected-after-ready".to_string(),
        value: Some(TreeValue {
            value: Some(tree_value::Value::File(File {
                id: vec![0xff; jj_server_common::FILE_ID_LENGTH],
                executable: true,
                copy_id: Vec::new(),
                size_bytes: Some(1234),
            })),
        }),
    }];
    store
        .put_tree(project_id, &wide_tree_id, &alt_small)
        .await
        .unwrap();
    let loaded_wide = store
        .get_tree(project_id, &wide_tree_id)
        .await
        .unwrap()
        .expect("ready wide tree must stay readable");
    assert_eq!(loaded_wide, original_entries);

    // 2. Interrupted staged tree (`Ready = FALSE` with partial `TreeEntries` committed) stays
    // invisible to readers until a retry completes all batches and flips `Ready = TRUE`.
    let staged_tree_id = vec![0xbb; jj_server_common::TREE_ID_LENGTH];
    let full_staged = make_entries(MAX_TREE_ENTRIES_PER_BATCH + 50, 0x22, 42);
    let mut partial_mutations = Vec::with_capacity(101);
    partial_mutations.push(build_tree_insert_mutation(
        project_id,
        &staged_tree_id,
        false,
    ));
    for entry in &full_staged[..100] {
        partial_mutations.push(build_tree_entry_insert_mutation(
            project_id,
            &staged_tree_id,
            entry,
        ));
    }
    store
        .db_client
        .write_only_transaction()
        .build()
        .write(partial_mutations)
        .await
        .unwrap();

    assert!(
        store
            .get_tree(project_id, &staged_tree_id)
            .await
            .unwrap()
            .is_none(),
        "unready staged tree must not be visible to get_tree"
    );
    assert!(
        !store
            .find_existing_trees(project_id, std::slice::from_ref(&staged_tree_id))
            .await
            .unwrap()
            .contains(&staged_tree_id),
        "unready staged tree must not appear in find_existing_trees"
    );

    store
        .put_tree(project_id, &staged_tree_id, &full_staged)
        .await
        .unwrap();
    assert!(
        store
            .find_existing_trees(project_id, std::slice::from_ref(&staged_tree_id))
            .await
            .unwrap()
            .contains(&staged_tree_id)
    );
    let recovered = store
        .get_tree(project_id, &staged_tree_id)
        .await
        .unwrap()
        .expect("recovered wide tree must be ready");
    assert_eq!(recovered, full_staged);
}

#[tokio::test]
async fn spanner_connect_validates_workspaces_schema_with_and_without_auto_migrate_emulator() {
    let Ok(emulator_host) = std::env::var("SPANNER_EMULATOR_HOST") else {
        return;
    };
    if emulator_host.trim().is_empty() {
        return;
    }
    let emulator_rest = std::env::var("SPANNER_EMULATOR_REST_HOST")
        .ok()
        .filter(|s| !s.trim().is_empty());

    let make_cfg = |prefix: &str, auto_migrate: bool| -> SpannerConnectConfig {
        let db_suffix = uuid::Uuid::new_v4().simple().to_string();
        SpannerConnectConfig {
            database: format!(
                "projects/test-project/instances/test-instance/databases/{prefix}_{}",
                &db_suffix[..10]
            ),
            endpoint: Some(emulator_host.clone()),
            admin_endpoint: emulator_rest.clone(),
            auto_migrate,
            emulator: true,
            ..Default::default()
        }
    };

    // 1. Empty database: auto_migrate=false must fail closed; auto_migrate=true creates schema
    //    and succeeds; subsequent auto_migrate=false reconnect succeeds.
    let mut empty_cfg = make_cfg("ws_empty", false);
    provision_emulator_database_with_ddl(&empty_cfg, &[])
        .await
        .unwrap();
    let err = SpannerMetadataStore::connect(&empty_cfg)
        .await
        .err()
        .expect("empty DB with auto_migrate=false must fail closed");
    assert!(
        matches!(err, StoreError::InvalidArgument(_)) && err.to_string().contains("Workspaces"),
        "empty DB auto_migrate=false: {err:?}"
    );
    empty_cfg.auto_migrate = true;
    let _migrated = SpannerMetadataStore::connect(&empty_cfg).await.unwrap();
    empty_cfg.auto_migrate = false;
    let _reopened = SpannerMetadataStore::connect(&empty_cfg).await.unwrap();

    // 2. Pre-provisioned valid schema connects cleanly with auto_migrate=false (databaseUser only).
    let valid_cfg = make_cfg("ws_valid", false);
    let valid_ddl = parse_ddl_statements(SPANNER_SCHEMA);
    provision_emulator_database_with_ddl(&valid_cfg, &valid_ddl)
        .await
        .unwrap();
    let _valid_store = SpannerMetadataStore::connect(&valid_cfg).await.unwrap();

    let repos_ddl = "CREATE TABLE Repositories (
            RepoId STRING(128) NOT NULL,
            ProjectId STRING(128) NOT NULL,
            Name STRING(256),
            OpHeads ARRAY<BYTES(64)> NOT NULL
        ) PRIMARY KEY(RepoId)"
        .to_string();

    // 3. Incompatible Workspaces schemas fail closed for BOTH auto_migrate=false and auto_migrate=true.
    let incompatible_cases: Vec<(&str, Vec<String>, &str, &str)> = vec![
        (
            "ws_badpk",
            vec![
                repos_ddl.clone(),
                "CREATE TABLE Workspaces (
                    RepoId STRING(128) NOT NULL,
                    WorkspaceName STRING(256) NOT NULL,
                    User STRING(256) NOT NULL,
                    CommitId BYTES(64) NOT NULL,
                    OperationId BYTES(64) NOT NULL,
                    TreeId BYTES(64) NOT NULL,
                    TreeIds ARRAY<BYTES(64)> NOT NULL,
                    ConflictLabels ARRAY<STRING(MAX)> NOT NULL,
                    SparsePatterns ARRAY<STRING(MAX)> NOT NULL
                ) PRIMARY KEY(RepoId, User, WorkspaceName),
                INTERLEAVE IN PARENT Repositories ON DELETE CASCADE"
                    .to_string(),
            ],
            "PRIMARY KEY(RepoId, WorkspaceName)",
            "PRIMARY KEY(RepoId, WorkspaceName)",
        ),
        (
            "ws_miss",
            vec![
                repos_ddl.clone(),
                "CREATE TABLE Workspaces (
                    RepoId STRING(128) NOT NULL,
                    WorkspaceName STRING(256) NOT NULL,
                    User STRING(256) NOT NULL,
                    CommitId BYTES(64) NOT NULL,
                    OperationId BYTES(64) NOT NULL,
                    TreeId BYTES(64) NOT NULL,
                    TreeIds ARRAY<BYTES(64)> NOT NULL,
                    SparsePatterns ARRAY<STRING(MAX)> NOT NULL
                ) PRIMARY KEY(RepoId, WorkspaceName),
                INTERLEAVE IN PARENT Repositories ON DELETE CASCADE"
                    .to_string(),
            ],
            "ConflictLabels",
            "conflictlabels",
        ),
        (
            "ws_null",
            vec![
                repos_ddl.clone(),
                "CREATE TABLE Workspaces (
                    RepoId STRING(128) NOT NULL,
                    WorkspaceName STRING(256) NOT NULL,
                    User STRING(256) NOT NULL,
                    CommitId BYTES(64) NOT NULL,
                    OperationId BYTES(64) NOT NULL,
                    TreeId BYTES(64) NOT NULL,
                    TreeIds ARRAY<BYTES(64)>,
                    ConflictLabels ARRAY<STRING(MAX)> NOT NULL,
                    SparsePatterns ARRAY<STRING(MAX)> NOT NULL
                ) PRIMARY KEY(RepoId, WorkspaceName),
                INTERLEAVE IN PARENT Repositories ON DELETE CASCADE"
                    .to_string(),
            ],
            "NOT NULL",
            "NOT NULL",
        ),
        (
            "ws_nullpk",
            vec![
                repos_ddl,
                "CREATE TABLE Workspaces (
                    RepoId STRING(128) NOT NULL,
                    WorkspaceName STRING(256),
                    User STRING(256) NOT NULL,
                    CommitId BYTES(64) NOT NULL,
                    OperationId BYTES(64) NOT NULL,
                    TreeId BYTES(64) NOT NULL,
                    TreeIds ARRAY<BYTES(64)> NOT NULL,
                    ConflictLabels ARRAY<STRING(MAX)> NOT NULL,
                    SparsePatterns ARRAY<STRING(MAX)> NOT NULL
                ) PRIMARY KEY(RepoId, WorkspaceName),
                INTERLEAVE IN PARENT Repositories ON DELETE CASCADE"
                    .to_string(),
            ],
            "WorkspaceName",
            "WorkspaceName",
        ),
        (
            "ws_view",
            vec!["CREATE VIEW Workspaces SQL SECURITY INVOKER AS SELECT 'r' AS RepoId".to_string()],
            "VIEW",
            "VIEW",
        ),
    ];

    for (prefix, ddl, expected_no_migrate, expected_migrate) in incompatible_cases {
        let mut cfg = make_cfg(prefix, false);
        provision_emulator_database_with_ddl(&cfg, &ddl)
            .await
            .unwrap();

        let err_no_migrate = SpannerMetadataStore::connect(&cfg)
            .await
            .err()
            .unwrap_or_else(|| panic!("{prefix} (auto_migrate=false): expected InvalidArgument"));
        assert!(
            matches!(err_no_migrate, StoreError::InvalidArgument(_))
                && err_no_migrate.to_string().contains(expected_no_migrate),
            "{prefix} (auto_migrate=false): expected {expected_no_migrate:?} in {err_no_migrate:?}"
        );

        cfg.auto_migrate = true;
        let err_migrate = SpannerMetadataStore::connect(&cfg)
            .await
            .err()
            .unwrap_or_else(|| panic!("{prefix} (auto_migrate=true): expected InvalidArgument"));
        assert!(
            matches!(err_migrate, StoreError::InvalidArgument(_))
                && err_migrate.to_string().contains(expected_migrate),
            "{prefix} (auto_migrate=true): expected {expected_migrate:?} in {err_migrate:?}"
        );
    }
}

#[test]
fn tx_retry_tracker_counts_retries_only_after_initial_attempt() {
    let shared = Arc::new(AtomicU64::new(0));
    let tracker = TxRetryTracker {
        attempts: AtomicUsize::new(0),
        counter: Some(Arc::clone(&shared)),
    };

    tracker.record_attempt();
    assert_eq!(shared.load(Ordering::Relaxed), 0);

    tracker.record_attempt();
    assert_eq!(shared.load(Ordering::Relaxed), 1);

    tracker.record_attempt();
    assert_eq!(shared.load(Ordering::Relaxed), 2);

    let no_counter = TxRetryTracker {
        attempts: AtomicUsize::new(0),
        counter: None,
    };
    no_counter.record_attempt();
    no_counter.record_attempt();
    assert_eq!(no_counter.attempts.load(Ordering::Relaxed), 2);
}

#[test]
fn delete_batch_helpers_clamp_limits_evaluate_project_binding_and_build_key_sets() {
    assert_eq!(clamp_delete_batch_limit(-10), 1);
    assert_eq!(clamp_delete_batch_limit(0), 1);
    assert_eq!(clamp_delete_batch_limit(2), 2);
    assert_eq!(
        clamp_delete_batch_limit(SPANNER_DELETE_BATCH_LIMIT),
        SPANNER_DELETE_BATCH_LIMIT
    );
    assert_eq!(
        clamp_delete_batch_limit(SPANNER_DELETE_BATCH_LIMIT + 10_000),
        SPANNER_DELETE_BATCH_LIMIT
    );

    assert_eq!(clamp_max_delete_batch_iterations(0), 1);
    assert_eq!(clamp_max_delete_batch_iterations(5), 5);
    assert_eq!(
        clamp_max_delete_batch_iterations(MAX_DELETE_BATCH_ITERATIONS + 500),
        MAX_DELETE_BATCH_ITERATIONS
    );

    // Absent repo returns RepoGone for both conditional and unconditional deletes.
    assert_eq!(
        evaluate_delete_repo_project("r", None, None, None, false).unwrap(),
        DeleteRepoProjectCheck::RepoGone
    );
    assert_eq!(
        evaluate_delete_repo_project("r", None, Some("proj-a"), Some("proj-a"), false).unwrap(),
        DeleteRepoProjectCheck::RepoGone
    );

    // Explicit expected_project_id matches on batch 0 (live or already-tombstoned retry) and
    // on subsequent tombstoned batches, fails with FailedPrecondition on batch 0 project mismatch,
    // and returns RepoGone if a subsequent batch (after batch 0 pinned and tombstoned the repo)
    // observes a recreated live repo under the same project or a replacement under another project.
    assert_eq!(
        evaluate_delete_repo_project("r", Some("proj-a"), Some("proj-a"), None, false).unwrap(),
        DeleteRepoProjectCheck::Proceed("proj-a")
    );
    assert_eq!(
        evaluate_delete_repo_project("r", Some("proj-a"), Some("proj-a"), None, true).unwrap(),
        DeleteRepoProjectCheck::Proceed("proj-a")
    );
    assert_eq!(
        evaluate_delete_repo_project("r", Some("proj-a"), Some("proj-a"), Some("proj-a"), true)
            .unwrap(),
        DeleteRepoProjectCheck::Proceed("proj-a")
    );
    assert_eq!(
        evaluate_delete_repo_project("r", Some("proj-a"), Some("proj-a"), Some("proj-a"), false)
            .unwrap(),
        DeleteRepoProjectCheck::RepoGone
    );
    assert!(matches!(
        evaluate_delete_repo_project("r", Some("proj-b"), Some("proj-a"), None, false),
        Err(StoreError::FailedPrecondition(_))
    ));
    assert!(matches!(
        evaluate_delete_repo_project("r", Some("proj-b"), Some("proj-a"), None, true),
        Err(StoreError::FailedPrecondition(_))
    ));
    assert_eq!(
        evaluate_delete_repo_project("r", Some("proj-b"), Some("proj-a"), Some("proj-a"), false)
            .unwrap(),
        DeleteRepoProjectCheck::RepoGone
    );
    assert_eq!(
        evaluate_delete_repo_project("r", Some("proj-b"), Some("proj-a"), Some("proj-a"), true)
            .unwrap(),
        DeleteRepoProjectCheck::RepoGone
    );

    // Unconditional delete proceeds on batch 0 (live or already-tombstoned retry) and matching
    // tombstoned batches, and returns RepoGone (Ok(false)) if replaced under another project or
    // recreated as a live repo under the same project.
    assert_eq!(
        evaluate_delete_repo_project("r", Some("proj-a"), None, None, false).unwrap(),
        DeleteRepoProjectCheck::Proceed("proj-a")
    );
    assert_eq!(
        evaluate_delete_repo_project("r", Some("proj-a"), None, None, true).unwrap(),
        DeleteRepoProjectCheck::Proceed("proj-a")
    );
    assert_eq!(
        evaluate_delete_repo_project("r", Some("proj-a"), None, Some("proj-a"), true).unwrap(),
        DeleteRepoProjectCheck::Proceed("proj-a")
    );
    assert_eq!(
        evaluate_delete_repo_project("r", Some("proj-a"), None, Some("proj-a"), false).unwrap(),
        DeleteRepoProjectCheck::RepoGone
    );
    assert_eq!(
        evaluate_delete_repo_project("r", Some("proj-b"), None, Some("proj-a"), false).unwrap(),
        DeleteRepoProjectCheck::RepoGone
    );
    assert_eq!(
        evaluate_delete_repo_project("r", Some("proj-b"), None, Some("proj-a"), true).unwrap(),
        DeleteRepoProjectCheck::RepoGone
    );

    let tombstone_mut = build_repo_tombstone_mutation("repo-del");
    let empty_heads: Vec<Vec<u8>> = Vec::new();
    let expected_tombstone = Mutation::new_update_builder("Repositories")
        .set("RepoId")
        .to("repo-del")
        .set("OpHeads")
        .to(&empty_heads)
        .build();
    assert_eq!(tombstone_mut, expected_tombstone);

    let ws_mut =
        build_workspace_delete_mutation("repo-del", &["ws-1".to_string(), "ws-2".to_string()]);
    let expected_ws_keys = KeySet::builder()
        .add_key(key!["repo-del", "ws-1"])
        .add_key(key!["repo-del", "ws-2"])
        .build();
    assert_eq!(ws_mut, Mutation::delete("Workspaces", expected_ws_keys));

    let op_ids = vec![vec![0x01; 16], vec![0x02; 16]];
    let op_mut = build_binary_child_delete_mutation("Operations", "repo-del", &op_ids);
    let expected_op_keys = KeySet::builder()
        .add_key(key!["repo-del", op_ids[0].as_slice()])
        .add_key(key!["repo-del", op_ids[1].as_slice()])
        .build();
    assert_eq!(op_mut, Mutation::delete("Operations", expected_op_keys));

    let view_ids = vec![vec![0xaa; 16]];
    let view_mut = build_binary_child_delete_mutation("Views", "repo-del", &view_ids);
    let expected_view_keys = KeySet::builder()
        .add_key(key!["repo-del", view_ids[0].as_slice()])
        .build();
    assert_eq!(view_mut, Mutation::delete("Views", expected_view_keys));
}
