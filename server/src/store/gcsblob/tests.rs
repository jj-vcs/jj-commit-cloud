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

use std::sync::Arc;

use super::*;
use bytes::Bytes;
use google_cloud_gax::error::rpc::Status as RpcStatus;
use google_cloud_gax::error::{CredentialsError, Error as GaxError};
use google_cloud_storage::error::ChecksumMismatch;

#[test]
fn loopback_endpoint_host_detection_rejects_remote_plaintext_endpoints() {
    for ok in [
        "127.0.0.1:4443",
        "127.0.0.1",
        "localhost:4443",
        "LOCALHOST",
        "[::1]:4443",
        "::1",
    ] {
        assert!(is_loopback_endpoint_host(ok), "{ok}");
    }
    for remote in [
        "storage.googleapis.com",
        "storage.googleapis.com:443",
        "gcs-emulator:4443",
        "10.0.0.5:4443",
        "[::1]evil.com",
        "localhost@evil.com",
        "127.0.0.1:0",
        "127.0.0.1:99999",
    ] {
        assert!(!is_loopback_endpoint_host(remote), "{remote}");
    }
}

#[test]
fn normalize_bucket_identifiers_enforces_gcs_naming_rules() {
    assert_eq!(
        normalize_bucket_identifiers("my-bucket_1.example").unwrap(),
        (
            "projects/_/buckets/my-bucket_1.example".to_string(),
            "gs://my-bucket_1.example".to_string()
        )
    );
    assert_eq!(
        normalize_bucket_identifiers("gs://abc/").unwrap(),
        ("projects/_/buckets/abc".to_string(), "gs://abc".to_string())
    );
    assert_eq!(
        normalize_bucket_identifiers("projects/_/buckets/jj-blobs-uc1").unwrap(),
        (
            "projects/_/buckets/jj-blobs-uc1".to_string(),
            "gs://jj-blobs-uc1".to_string()
        )
    );
    let max_len = "a".repeat(222);
    assert!(normalize_bucket_identifiers(&max_len).is_ok());

    let too_long = "a".repeat(223);
    for invalid in [
        "",
        "ab",
        &too_long,
        ".",
        "..",
        "...",
        "a..b",
        ".abc",
        "abc.",
        "-abc",
        "abc-",
        "_abc",
        "abc_",
        "UPPER",
        "projects/my-proj/buckets/jj-blobs",
        "foo/bar/buckets/jj-blobs",
        "gs://my-bucket/extra",
        "gs://my-bucket//",
        "projects/_/buckets/",
        "\r\n",
        "my-bucket\n",
        "gs://my-bucket\r\n",
        "\tmy-bucket",
        "my-bucket\t",
        "my-\0bucket",
    ] {
        let err = normalize_bucket_identifiers(invalid).unwrap_err();
        assert!(
            matches!(err, StoreError::InvalidArgument(_)),
            "expected InvalidArgument for {invalid:?}, got {err:?}"
        );
    }
}

#[test]
fn object_key_enforces_1_to_64_byte_blob_ids() {
    assert!(matches!(
        GcsBlobStore::<DefaultStorage>::object_key(&[]),
        Err(StoreError::InvalidArgument(_))
    ));
    assert!(GcsBlobStore::<DefaultStorage>::object_key(&[0xab; 64]).is_ok());
    assert!(matches!(
        GcsBlobStore::<DefaultStorage>::object_key(&[0xab; 65]),
        Err(StoreError::InvalidArgument(_))
    ));
}

#[test]
fn strict_endpoint_validation_covers_http_https_and_portless_loopback() {
    let ep = parse_gcs_endpoint("HTTP://localhost", false).unwrap();
    assert!(ep.is_http);
    assert_eq!(ep.url, "http://localhost");
    assert_eq!(ep.host_header, "localhost");
    assert_eq!(ep.connect_addr, "localhost:80");

    let ep = parse_gcs_endpoint("http://127.0.0.1", false).unwrap();
    assert!(ep.is_http);
    assert_eq!(ep.connect_addr, "127.0.0.1:80");

    let ep = parse_gcs_endpoint("http://[::1]", false).unwrap();
    assert!(ep.is_http);
    assert_eq!(ep.url, "http://[::1]");
    assert_eq!(ep.host_header, "[::1]");
    assert_eq!(ep.connect_addr, "[::1]:80");

    let ep = parse_gcs_endpoint("::1", false).unwrap();
    assert!(ep.is_http);
    assert_eq!(ep.url, "http://[::1]");
    assert_eq!(ep.connect_addr, "[::1]:80");

    let ep = parse_gcs_endpoint("HTTPS://storage.googleapis.com:443/storage", false).unwrap();
    assert!(!ep.is_http);
    assert_eq!(ep.url, "https://storage.googleapis.com:443/storage");
    assert_eq!(ep.connect_addr, "storage.googleapis.com:443");

    let ep = parse_gcs_endpoint("gcs-emulator", true).unwrap();
    assert!(ep.is_http);
    assert_eq!(ep.url, "http://gcs-emulator");
    assert_eq!(ep.connect_addr, "gcs-emulator:80");

    let ep = parse_gcs_endpoint("http://127.0.0.1:4443/", false).unwrap();
    assert!(ep.is_http);
    assert_eq!(ep.url, "http://127.0.0.1:4443");

    let remote_http_err = parse_gcs_endpoint("http://storage.googleapis.com:4443", false)
        .unwrap_err()
        .to_string();
    assert!(
        remote_http_err.contains("unless host is loopback or emulator mode is enabled"),
        "unexpected plaintext error wording: {remote_http_err}"
    );

    assert!(matches!(
        parse_gcs_endpoint("gcs-emulator/prefix", true),
        Err(StoreError::InvalidArgument(_))
    ));

    for invalid in [
        "",
        "   ",
        "https://",
        "http://",
        "https:///path",
        "https://:443",
        "https://user:pass@storage.googleapis.com",
        "http://127.0.0.1@evil.example:4443",
        "https://storage.googleapis.com?foo=bar",
        "https://storage.googleapis.com#frag",
        "http://127.0.0.1:4443\r\nX-Injected: 1",
        "https://storage.googleapis.com\n",
        "http://127.0.0.1:4443/bad path",
        "http://127.0.0.1:4443/prefix",
        "http://localhost:4443/storage/v1",
        "http://127.0.0.1:4443//",
        "http://[::1]evil.example:4443",
        "https://[::1]trailing",
        "https://[not-ipv6]:443",
        "https://[::1",
        "https://::1",
        "https://storage.googleapis.com:",
        "https://storage.googleapis.com:0",
        "https://storage.googleapis.com:65536",
        "https://storage.googleapis.com:abc",
        "https://storage.googleapis.com:+443",
        "HTTP://storage.googleapis.com",
        "http://storage.googleapis.com:4443",
        "storage.googleapis.com",
        "ftp://127.0.0.1:4443",
    ] {
        let err = parse_gcs_endpoint(invalid, false).unwrap_err();
        assert!(
            matches!(err, StoreError::InvalidArgument(_)),
            "expected InvalidArgument for {invalid:?}, got {err:?}"
        );
    }
}

#[test]
fn parse_gcs_endpoint_escapes_control_characters_in_error_messages() {
    for raw in [
        "http://127.0.0.1:4443\r\nX-Injected: 1",
        "https://storage.googleapis.com\n",
        "https://storage.googleapis.com\0evil",
        "http://127.0.0.1:4443\tbad",
        "\r\n",
    ] {
        let err = parse_gcs_endpoint(raw, false).unwrap_err();
        let StoreError::InvalidArgument(msg) = err else {
            panic!("expected InvalidArgument for {raw:?}, got {err:?}");
        };
        let escaped = format!("{raw:?}");
        assert!(
            msg.contains("contains control characters") && msg.contains(&escaped),
            "expected Debug-escaped {escaped} in error message for {raw:?}, got: {msg}"
        );
        assert!(
            !msg.bytes().any(|b| b.is_ascii_control()),
            "error message for {raw:?} leaked raw control character: {msg:?}"
        );
    }
}

#[test]
fn map_gcs_err_maps_transport_auth_rpc_and_http_status_codes() {
    let assert_sanitized_backend_auth = |mapped: StoreError, leaked_secret: &str, ctx: &str| {
        let StoreError::Backend(msg) = &mapped else {
            panic!("{ctx}: expected StoreError::Backend, got {mapped:?}");
        };
        assert_eq!(msg, BACKEND_AUTH_ERROR_MSG, "{ctx}");
        assert!(
            !msg.contains(leaked_secret),
            "{ctx}: backend auth error leaked raw details: {msg:?}"
        );
        let status = tonic::Status::from(mapped);
        assert_eq!(
            status.code(),
            tonic::Code::Internal,
            "{ctx}: backend auth failures must map to INTERNAL, never UNAUTHENTICATED/PERMISSION_DENIED"
        );
    };

    let auth_err = GaxError::authentication(CredentialsError::from_source(
        false,
        std::io::Error::other("missing credentials for svc@proj.iam"),
    ));
    assert_sanitized_backend_auth(
        map_gcs_err(auth_err),
        "svc@proj.iam",
        "credentials auth error",
    );

    for transport_err in [
        GaxError::connect("dns failed"),
        GaxError::timeout("deadline exceeded"),
        GaxError::io("connection reset"),
        GaxError::exhausted("retry budget exhausted"),
    ] {
        let mapped = map_gcs_err(transport_err);
        assert!(
            matches!(mapped, StoreError::Unavailable(_)),
            "expected Unavailable, got {mapped:?}"
        );
    }

    for (code, check) in [
        (400u16, "invalid"),
        (401, "auth_backend"),
        (403, "auth_backend"),
        (408, "unavail"),
        (416, "range"),
        (429, "exhausted"),
        (500, "unavail"),
        (502, "unavail"),
        (503, "unavail"),
        (504, "unavail"),
        (418, "backend"),
    ] {
        let err = GaxError::http(
            code,
            Default::default(),
            Bytes::from_static(b"raw-upstream-secret-body"),
        );
        let mapped = map_gcs_err(err);
        if check == "auth_backend" {
            assert_sanitized_backend_auth(
                mapped,
                "raw-upstream-secret-body",
                &format!("HTTP {code}"),
            );
            continue;
        }
        let ok = match check {
            "invalid" => matches!(mapped, StoreError::InvalidArgument(_)),
            "unavail" => matches!(mapped, StoreError::Unavailable(_)),
            "range" => matches!(mapped, StoreError::OutOfRange(_)),
            "exhausted" => matches!(mapped, StoreError::ResourceExhausted(_)),
            "backend" => matches!(mapped, StoreError::Backend(_)),
            _ => unreachable!(),
        };
        assert!(ok, "HTTP {code} mapped to unexpected variant {mapped:?}");
    }

    for (rpc_code, label) in [
        (RpcCode::Unauthenticated, "RPC Unauthenticated"),
        (RpcCode::PermissionDenied, "RPC PermissionDenied"),
    ] {
        let rpc_err = GaxError::service(
            RpcStatus::default()
                .set_code(rpc_code)
                .set_message("raw-iam-binding-detail"),
        );
        assert_sanitized_backend_auth(map_gcs_err(rpc_err), "raw-iam-binding-detail", label);
    }

    let read_crc_err = GaxError::deser(ReadError::ChecksumMismatch(ChecksumMismatch::Crc32c {
        got: 1,
        want: 2,
    }));
    assert!(matches!(
        map_gcs_err(read_crc_err),
        StoreError::Corruption(_)
    ));

    let write_crc_err = GaxError::ser(WriteError::ChecksumMismatch {
        mismatch: ChecksumMismatch::Crc32c { got: 3, want: 4 },
        object: Box::default(),
    });
    assert!(matches!(
        map_gcs_err(write_crc_err),
        StoreError::Corruption(_)
    ));
}

#[test]
fn parse_content_range_total_extracts_size_from_416_headers() {
    let mut headers = tonic::codegen::http::HeaderMap::new();
    headers.insert(
        "content-range",
        tonic::codegen::http::HeaderValue::from_static("bytes */42"),
    );
    let err = GaxError::http(416, headers, Bytes::new());
    assert_eq!(parse_content_range_total(&err), Some(42));
}

#[tokio::test]
async fn ensure_emulator_bucket_http10_sends_host_header_and_handles_200_and_409() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    for status_line in ["HTTP/1.0 200 OK", "HTTP/1.0 409 Conflict"] {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let status_owned = status_line.to_string();
        let server_task = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut buf = [0u8; 1024];
            let n = stream.read(&mut buf).await.unwrap();
            let req = String::from_utf8_lossy(&buf[..n]).into_owned();
            let resp = format!("{status_owned}\r\nContent-Length: 2\r\n\r\n{{}}");
            stream.write_all(resp.as_bytes()).await.unwrap();
            req
        });

        ensure_emulator_bucket_http10(&addr.to_string(), "localhost", "test-bucket")
            .await
            .unwrap();
        let received = server_task.await.unwrap();
        assert!(received.starts_with("POST /storage/v1/b?project=local-project HTTP/1.0\r\n"));
        assert!(received.contains("Host: localhost\r\n"));
        assert!(received.contains("Connection: close\r\n"));
        assert!(received.contains("\"test-bucket\""));
    }

    // Oversized emulator responses are capped at MAX_EMULATOR_RESPONSE_BYTES without failing.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server_task = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut buf = [0u8; 1024];
        let _ = stream.read(&mut buf).await;
        let header = b"HTTP/1.0 200 OK\r\nContent-Type: application/json\r\n\r\n";
        let _ = stream.write_all(header).await;
        let chunk = vec![b' '; 16 * 1024];
        for _ in 0..8 {
            if stream.write_all(&chunk).await.is_err() {
                break;
            }
        }
    });
    ensure_emulator_bucket_http10(&addr.to_string(), "localhost", "big-resp-bucket")
        .await
        .unwrap();
    server_task.await.unwrap();
}

#[test]
fn parse_http_status_code_enforces_rfc9112_status_line() {
    for (input, expected) in [
        (&b"HTTP/1.0 200 OK\r\n\r\n"[..], Some(200)),
        (&b"HTTP/1.1 503 Service Unavailable\r\n\r\n"[..], Some(503)),
        (&b"HTTP/1.1 409\n"[..], Some(409)),
        (&b"HTTP/1.1 409\r\n"[..], Some(409)),
        (&b"HTTP/1.1 100 Continue\r\n"[..], Some(100)),
        (&b"HTTP/1.1 599 Custom\r\n"[..], Some(599)),
        // RFC 9112 allows non-UTF-8 `obs-text` bytes in reason-phrase and response body.
        (&b"HTTP/1.1 200 \xff\xfe obs-text\r\n\r\n"[..], Some(200)),
        (&b"HTTP/1.1 200 OK\r\n\r\n\xff\xfe"[..], Some(200)),
    ] {
        assert_eq!(parse_http_status_code(input), expected, "input={input:?}");
    }

    for invalid in [
        &b""[..],
        &b"HTTP/1.1 200 OK"[..],
        &b"HTTP/1.1 200"[..],
        &b"HTTP/1.1 200 OK\r"[..],
        &b" HTTP/1.1 200 OK\r\n"[..],
        &b"\tHTTP/1.1 200 OK\r\n"[..],
        &b"HTTP/1.1  200 OK\r\n"[..],
        &b"HTTP/1.1\t200 OK\r\n"[..],
        &b"HTTP/1.1 200\tOK\r\n"[..],
        &b"HTTP/1.1\r200 OK\r\n"[..],
        &b"HTTP/1.1 200\r\r\n"[..],
        &b"HTTP/1.1 200OK\r\n"[..],
        &b"HTTP/1.1 000 Bad\r\n"[..],
        &b"HTTP/1.1 099 Bad\r\n"[..],
        &b"HTTP/1.1 600 Bad\r\n"[..],
        &b"HTTP/1.1 999 Bad\r\n"[..],
        &b"HTTP/1.1 +200 OK\r\n"[..],
        &b"HTTP/2.0 200 OK\r\n"[..],
        &b"HTTP/1.10 200 OK\r\n"[..],
        &b"GARBAGE 200 OK\r\n"[..],
        &b"GARBAGE\r\n"[..],
    ] {
        assert_eq!(
            parse_http_status_code(invalid),
            None,
            "expected None for invalid status line {invalid:?}"
        );
    }
}

#[tokio::test]
async fn ensure_emulator_bucket_http10_retries_on_5xx_until_success() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    // Two HTTP 503 responses followed by HTTP 200 succeed via retries.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let attempts = Arc::new(AtomicUsize::new(0));
    let attempts_bg = Arc::clone(&attempts);
    let server_task = tokio::spawn(async move {
        for _ in 0..3 {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut buf = [0u8; 1024];
            let _ = stream.read(&mut buf).await.unwrap();
            let attempt = attempts_bg.fetch_add(1, Ordering::SeqCst);
            let resp: &[u8] = if attempt < 2 {
                b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 11\r\nConnection: close\r\n\r\nunavailable"
            } else {
                b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}"
            };
            stream.write_all(resp).await.unwrap();
            let _ = stream.shutdown().await;
        }
    });

    ensure_emulator_bucket_http10(&addr.to_string(), "localhost", "retry-503-bucket")
        .await
        .unwrap();
    server_task.await.unwrap();
    assert_eq!(attempts.load(Ordering::SeqCst), 3);

    // Truncated HTTP status lines and EOF mid-header retry as UnexpectedEof until complete head.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let trunc_attempts = Arc::new(AtomicUsize::new(0));
    let trunc_bg = Arc::clone(&trunc_attempts);
    let server_task = tokio::spawn(async move {
        let responses: [&[u8]; 4] = [
            b"HTTP",
            b"HTTP/1.1 200",
            b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n",
            b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\n{}",
        ];
        for resp in responses {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut buf = [0u8; 1024];
            let _ = stream.read(&mut buf).await.unwrap();
            trunc_bg.fetch_add(1, Ordering::SeqCst);
            stream.write_all(resp).await.unwrap();
            let _ = stream.shutdown().await;
        }
    });

    ensure_emulator_bucket_http10(&addr.to_string(), "localhost", "trunc-retry-bucket")
        .await
        .unwrap();
    server_task.await.unwrap();
    assert_eq!(trunc_attempts.load(Ordering::SeqCst), 4);

    // Complete non-HTTP garbage fails immediately with a clear malformed-response error.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let garbage_attempts = Arc::new(AtomicUsize::new(0));
    let garbage_bg = Arc::clone(&garbage_attempts);
    let server_task = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut buf = [0u8; 1024];
        let _ = stream.read(&mut buf).await.unwrap();
        garbage_bg.fetch_add(1, Ordering::SeqCst);
        stream.write_all(b"GARBAGE\r\n").await.unwrap();
        let _ = stream.shutdown().await;
    });

    let err = ensure_emulator_bucket_http10(&addr.to_string(), "localhost", "garbage-bucket")
        .await
        .unwrap_err();
    server_task.await.unwrap();
    assert!(
        matches!(&err, StoreError::Unavailable(msg) if msg.contains("malformed HTTP response") && !msg.contains("HTTP 0")),
        "expected malformed HTTP response error without HTTP 0, got {err:?}"
    );
    assert_eq!(garbage_attempts.load(Ordering::SeqCst), 1);

    // Non-5xx errors fail immediately without retrying.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let bad_req_attempts = Arc::new(AtomicUsize::new(0));
    let bad_req_bg = Arc::clone(&bad_req_attempts);
    let server_task = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut buf = [0u8; 1024];
        let _ = stream.read(&mut buf).await.unwrap();
        bad_req_bg.fetch_add(1, Ordering::SeqCst);
        stream
            .write_all(
                b"HTTP/1.1 400 Bad Request\r\nContent-Length: 3\r\nConnection: close\r\n\r\nbad",
            )
            .await
            .unwrap();
        let _ = stream.shutdown().await;
    });

    let err = ensure_emulator_bucket_http10(&addr.to_string(), "localhost", "bad-req-bucket")
        .await
        .unwrap_err();
    server_task.await.unwrap();
    assert!(
        matches!(&err, StoreError::Unavailable(msg) if msg.contains("HTTP 400")),
        "expected Unavailable(HTTP 400), got {err:?}"
    );
    assert_eq!(bad_req_attempts.load(Ordering::SeqCst), 1);

    // Persistent 5xx stops retrying once the deadline expires and surfaces the 5xx status.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let persistent_attempts = Arc::new(AtomicUsize::new(0));
    let persistent_bg = Arc::clone(&persistent_attempts);
    let server_task = tokio::spawn(async move {
        loop {
            let Ok((mut stream, _)) = listener.accept().await else {
                break;
            };
            let mut buf = [0u8; 1024];
            let _ = stream.read(&mut buf).await;
            persistent_bg.fetch_add(1, Ordering::SeqCst);
            let _ = stream
                .write_all(
                    b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 11\r\nConnection: close\r\n\r\nunavailable",
                )
                .await;
            let _ = stream.shutdown().await;
        }
    });

    let err = ensure_emulator_bucket_http10_with_timing(
        &addr.to_string(),
        "localhost",
        "persistent-503-bucket",
        Duration::from_millis(250),
        Duration::from_millis(40),
    )
    .await
    .unwrap_err();
    server_task.abort();
    assert!(
        matches!(&err, StoreError::Unavailable(msg) if msg.contains("HTTP 503")),
        "expected Unavailable(HTTP 503), got {err:?}"
    );
    assert!(
        persistent_attempts.load(Ordering::SeqCst) >= 2,
        "expected multiple retry attempts before deadline, got {}",
        persistent_attempts.load(Ordering::SeqCst)
    );

    // A deadline-clipped final attempt timeout preserves the prior HTTP 503 error.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let clipped_attempts = Arc::new(AtomicUsize::new(0));
    let clipped_bg = Arc::clone(&clipped_attempts);
    let server_task = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut buf = [0u8; 1024];
        let _ = stream.read(&mut buf).await;
        clipped_bg.fetch_add(1, Ordering::SeqCst);
        let _ = stream
            .write_all(
                b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 11\r\nConnection: close\r\n\r\nunavailable",
            )
            .await;
        let _ = stream.shutdown().await;

        // Second attempt holds the socket open until the clipped deadline fires.
        let (mut stream, _) = listener.accept().await.unwrap();
        let _ = stream.read(&mut buf).await;
        clipped_bg.fetch_add(1, Ordering::SeqCst);
        tokio::time::sleep(Duration::from_secs(5)).await;
    });

    let err = ensure_emulator_bucket_http10_with_timing(
        &addr.to_string(),
        "localhost",
        "clipped-503-bucket",
        Duration::from_millis(200),
        Duration::from_millis(40),
    )
    .await
    .unwrap_err();
    server_task.abort();
    assert!(
        matches!(&err, StoreError::Unavailable(msg) if msg.contains("HTTP 503")),
        "expected clipped deadline to preserve prior HTTP 503 error, got {err:?}"
    );
    assert_eq!(clipped_attempts.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn gcs_blob_store_connect_skips_emulator_bucket_init_when_emulator_false() {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use tokio::io::AsyncWriteExt;

    use crate::store::BlobStore;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let total_requests = Arc::new(AtomicUsize::new(0));
    let bucket_create_calls = Arc::new(AtomicUsize::new(0));
    let get_calls = Arc::new(AtomicUsize::new(0));
    let saw_auth_header = Arc::new(AtomicBool::new(false));
    let payload = Bytes::from_static(b"loopback proxy payload");

    let total_bg = Arc::clone(&total_requests);
    let bucket_bg = Arc::clone(&bucket_create_calls);
    let get_bg = Arc::clone(&get_calls);
    let auth_bg = Arc::clone(&saw_auth_header);
    let payload_bg = payload.clone();
    let server = tokio::spawn(async move {
        loop {
            let Ok((mut stream, _)) = listener.accept().await else {
                break;
            };
            let total = Arc::clone(&total_bg);
            let bucket = Arc::clone(&bucket_bg);
            let gets = Arc::clone(&get_bg);
            let auth = Arc::clone(&auth_bg);
            let body = payload_bg.clone();
            tokio::spawn(async move {
                let Some((req_line, headers)) =
                    read_http_request_head_and_drain_body(&mut stream).await
                else {
                    return;
                };
                total.fetch_add(1, Ordering::SeqCst);
                if headers.iter().any(|(k, _)| k == "authorization") {
                    auth.store(true, Ordering::SeqCst);
                }
                if req_line.starts_with("POST /storage/v1/b") {
                    bucket.fetch_add(1, Ordering::SeqCst);
                    let _ = stream
                        .write_all(
                            b"HTTP/1.0 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}",
                        )
                        .await;
                    let _ = stream.shutdown().await;
                    return;
                }
                gets.fetch_add(1, Ordering::SeqCst);
                let head = format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nx-goog-generation: 1\r\nx-goog-stored-content-length: {}\r\nConnection: close\r\n\r\n",
                    body.len(),
                    body.len()
                );
                let _ = stream.write_all(head.as_bytes()).await;
                let _ = stream.write_all(&body).await;
                let _ = stream.shutdown().await;
            });
        }
    });

    let endpoint = format!("http://{addr}");
    let store = GcsBlobStore::connect(&GcsConnectConfig {
        bucket: "non-emulator-bucket".to_string(),
        endpoint: Some(endpoint.clone()),
        emulator: false,
        disable_read_retries: false,
    })
    .await
    .unwrap();
    assert_eq!(
        total_requests.load(Ordering::SeqCst),
        0,
        "connect with emulator=false must not issue HTTP requests"
    );
    assert_eq!(
        bucket_create_calls.load(Ordering::SeqCst),
        0,
        "connect with emulator=false must not trigger ensure_emulator_bucket_http10"
    );

    let blob_id = [0x99u8; 20];
    assert_eq!(store.get_blob(&blob_id).await.unwrap(), Some(payload));
    assert_eq!(get_calls.load(Ordering::SeqCst), 1);
    assert_eq!(bucket_create_calls.load(Ordering::SeqCst), 0);
    assert!(
        !saw_auth_header.load(Ordering::SeqCst),
        "plaintext HTTP loopback endpoint must not transmit Authorization headers"
    );

    // Contrast: `emulator: true` triggers bucket auto-creation on connect.
    let _emulator_store = GcsBlobStore::connect(&GcsConnectConfig {
        bucket: "emulator-bucket".to_string(),
        endpoint: Some(endpoint),
        emulator: true,
        disable_read_retries: false,
    })
    .await
    .unwrap();
    assert_eq!(bucket_create_calls.load(Ordering::SeqCst), 1);

    server.abort();
}

#[tokio::test]
async fn verify_exact_eof_zero_size_uses_bounded_one_byte_probe() {
    use std::sync::Mutex;

    use google_cloud_storage::model::ReadObjectRequest;
    use google_cloud_storage::model_ext::ObjectHighlights;
    use google_cloud_storage::read_object::ReadObjectResponse;
    use google_cloud_storage::request_options::RequestOptions;

    #[derive(Clone, Debug)]
    enum Mode {
        Missing,
        EmptyOutOfRange,
        EmptyBody,
        Oversized,
    }

    #[derive(Debug)]
    struct ProbeStub {
        mode: Mutex<Mode>,
        ranges: Mutex<Vec<(i64, i64)>>,
    }

    impl google_cloud_storage::stub::Storage for ProbeStub {
        async fn read_object(
            &self,
            req: ReadObjectRequest,
            _options: RequestOptions,
        ) -> google_cloud_storage::Result<ReadObjectResponse> {
            self.ranges
                .lock()
                .unwrap()
                .push((req.read_offset, req.read_limit));
            let mode = self.mode.lock().unwrap().clone();
            match mode {
                Mode::Missing => Err(GaxError::service(
                    RpcStatus::default().set_code(RpcCode::NotFound),
                )),
                Mode::EmptyOutOfRange => Err(GaxError::service(
                    RpcStatus::default().set_code(RpcCode::OutOfRange),
                )),
                Mode::EmptyBody => Ok(ReadObjectResponse::from_source(
                    ObjectHighlights::default(),
                    Bytes::new(),
                )),
                Mode::Oversized => Ok(ReadObjectResponse::from_source(
                    ObjectHighlights::default(),
                    Bytes::from_static(b"x"),
                )),
            }
        }
    }

    let stub = Arc::new(ProbeStub {
        mode: Mutex::new(Mode::Missing),
        ranges: Mutex::new(Vec::new()),
    });
    let store = GcsBlobStore::from_storage(
        "gs://zero-probe-bucket",
        Storage::<ProbeStub>::from_stub(stub.clone()),
    )
    .unwrap();
    let blob_id = [0xab; 20];
    let key = GcsBlobStore::<ProbeStub>::object_key(&blob_id).unwrap();

    assert_eq!(
        store.verify_exact_eof(&blob_id, &key, 0).await.unwrap(),
        None
    );

    *stub.mode.lock().unwrap() = Mode::EmptyOutOfRange;
    assert_eq!(
        store.verify_exact_eof(&blob_id, &key, 0).await.unwrap(),
        Some(())
    );

    *stub.mode.lock().unwrap() = Mode::EmptyBody;
    assert_eq!(
        store.verify_exact_eof(&blob_id, &key, 0).await.unwrap(),
        Some(())
    );

    *stub.mode.lock().unwrap() = Mode::Oversized;
    assert!(matches!(
        store.verify_exact_eof(&blob_id, &key, 0).await,
        Err(StoreError::Corruption(_))
    ));

    let ranges = stub.ranges.lock().unwrap().clone();
    assert_eq!(ranges, vec![(0, 1), (0, 1), (0, 1), (0, 1)]);
}

mod streaming_validation_tests {
    use std::collections::{HashMap, VecDeque};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use bytes::{Bytes, BytesMut};
    use google_cloud_gax::error::Error as GaxError;
    use google_cloud_gax::error::rpc::{Code as RpcCode, Status as RpcStatus};
    use google_cloud_storage::client::Storage;
    use google_cloud_storage::model::ReadObjectRequest;
    use google_cloud_storage::model_ext::ObjectHighlights;
    use google_cloud_storage::read_object::ReadObjectResponse;
    use google_cloud_storage::request_options::RequestOptions;
    use google_cloud_storage::streaming_source::{SizeHint, StreamingSource};

    use super::*;
    use crate::store::replicatedblob::SMALL_BLOB_MAX_BYTES;
    use crate::store::{
        BlobRecord, BlobStore, CompositeStore, MemoryMetadataStore, MetadataStore,
        ReplicatedBlobStore, ReplicatedBlobStoreConfig,
    };

    #[derive(Clone, Debug)]
    enum StubObject {
        Bytes {
            data: Bytes,
            /// `None` reports `data.len() as i64`, mirroring real Cloud Storage.
            /// `Some(size)` overrides `ObjectHighlights.size` (e.g. `0` when omitted or `-1`).
            reported_size: Option<i64>,
        },
        Chunks {
            reported_size: i64,
            chunks: Vec<Result<Bytes, String>>,
        },
    }

    struct ChunkedSource {
        chunks: VecDeque<Result<Bytes, String>>,
        polled: Arc<AtomicUsize>,
    }

    impl StreamingSource for ChunkedSource {
        type Error = std::io::Error;

        async fn next(&mut self) -> Option<Result<Bytes, Self::Error>> {
            let item = self.chunks.pop_front()?;
            self.polled.fetch_add(1, Ordering::SeqCst);
            Some(item.map_err(std::io::Error::other))
        }

        async fn size_hint(&self) -> Result<SizeHint, Self::Error> {
            Ok(SizeHint::default())
        }
    }

    #[derive(Debug, Default)]
    struct TestGcsStub {
        objects: Mutex<HashMap<(String, String), StubObject>>,
        write_calls: AtomicUsize,
        chunks_polled: Arc<AtomicUsize>,
    }

    impl TestGcsStub {
        fn put_raw(
            &self,
            bucket_id: &str,
            blob_id: &[u8],
            data: Bytes,
            reported_size: Option<i64>,
        ) {
            let key = GcsBlobStore::<TestGcsStub>::object_key(blob_id).unwrap();
            let bucket_resource = format!("projects/_/buckets/{bucket_id}");
            self.objects.lock().unwrap().insert(
                (bucket_resource, key),
                StubObject::Bytes {
                    data,
                    reported_size,
                },
            );
        }

        fn put_chunks(
            &self,
            bucket_id: &str,
            blob_id: &[u8],
            reported_size: i64,
            chunks: Vec<Result<Bytes, String>>,
        ) {
            let key = GcsBlobStore::<TestGcsStub>::object_key(blob_id).unwrap();
            let bucket_resource = format!("projects/_/buckets/{bucket_id}");
            self.objects.lock().unwrap().insert(
                (bucket_resource, key),
                StubObject::Chunks {
                    reported_size,
                    chunks,
                },
            );
        }
    }

    impl google_cloud_storage::stub::Storage for TestGcsStub {
        async fn read_object(
            &self,
            req: ReadObjectRequest,
            _options: RequestOptions,
        ) -> google_cloud_storage::Result<ReadObjectResponse> {
            let entry = self
                .objects
                .lock()
                .unwrap()
                .get(&(req.bucket.clone(), req.object.clone()))
                .cloned();
            let Some(entry) = entry else {
                return Err(GaxError::service(
                    RpcStatus::default().set_code(RpcCode::NotFound),
                ));
            };
            match entry {
                StubObject::Bytes {
                    data,
                    reported_size,
                } => {
                    let total = data.len() as i64;
                    let start = req.read_offset.max(0) as usize;
                    if (total == 0 && (start > 0 || req.read_limit > 0))
                        || (total > 0 && start >= data.len())
                    {
                        return Err(GaxError::service(
                            RpcStatus::default().set_code(RpcCode::OutOfRange),
                        ));
                    }
                    let end = if req.read_limit > 0 {
                        start
                            .saturating_add(req.read_limit as usize)
                            .min(data.len())
                    } else {
                        data.len()
                    };
                    let mut highlights = ObjectHighlights::default();
                    highlights.size = reported_size.unwrap_or(total);
                    Ok(ReadObjectResponse::from_source(
                        highlights,
                        data.slice(start..end),
                    ))
                }
                StubObject::Chunks {
                    reported_size,
                    chunks,
                } => {
                    let mut highlights = ObjectHighlights::default();
                    highlights.size = reported_size;
                    let source = ChunkedSource {
                        chunks: VecDeque::from(chunks),
                        polled: Arc::clone(&self.chunks_polled),
                    };
                    Ok(ReadObjectResponse::from_source(highlights, source))
                }
            }
        }

        async fn write_object_buffered<P>(
            &self,
            _payload: P,
            _req: google_cloud_storage::model_ext::WriteObjectRequest,
            _options: RequestOptions,
        ) -> google_cloud_storage::Result<google_cloud_storage::model::Object>
        where
            P: StreamingSource + Send + Sync + 'static,
        {
            self.write_calls.fetch_add(1, Ordering::SeqCst);
            Ok(google_cloud_storage::model::Object::default())
        }
    }

    async fn drain_rx(
        mut rx: tokio::sync::mpsc::Receiver<StoreResult<Bytes>>,
    ) -> StoreResult<Bytes> {
        let mut out = BytesMut::new();
        while let Some(item) = rx.recv().await {
            out.extend_from_slice(&item?);
        }
        Ok(out.freeze())
    }

    #[test]
    fn gcs_and_replicated_gcs_report_uncapped_max_blob_size_bytes() {
        let stub = Arc::new(TestGcsStub::default());
        let gcs: Arc<dyn BlobStore> = Arc::new(
            GcsBlobStore::from_storage(
                "gs://uncapped-primary",
                Storage::<TestGcsStub>::from_stub(stub),
            )
            .unwrap(),
        );
        assert_eq!(gcs.max_blob_size_bytes(), None);

        // Wrapping an uncapped Cloud Storage primary with a capped peer still leaves
        // synchronous uploads uncapped (peer fan-out is best-effort).
        let capped_peer: Arc<dyn BlobStore> = Arc::new(
            crate::store::MemoryBlobStore::with_location("gs://mem-peer"),
        );
        assert_eq!(
            capped_peer.max_blob_size_bytes(),
            Some(crate::store::DEFAULT_STREAM_MEMORY_BUDGET_BYTES as u64)
        );
        let metadata: Arc<dyn MetadataStore> = Arc::new(MemoryMetadataStore::new());
        let repl = Arc::new(ReplicatedBlobStore::new(
            gcs,
            vec![capped_peer],
            metadata.clone(),
            ReplicatedBlobStoreConfig::default(),
        ));
        assert_eq!(repl.max_blob_size_bytes(), None);
        let composite = CompositeStore::new(metadata, repl);
        assert_eq!(composite.max_blob_size_bytes(), None);
    }

    #[tokio::test]
    async fn interior_range_reads_reject_mismatched_or_negative_reported_size() {
        let stub = Arc::new(TestGcsStub::default());
        let store = Arc::new(
            GcsBlobStore::from_storage(
                "gs://interior-range-bucket",
                Storage::<TestGcsStub>::from_stub(stub.clone()),
            )
            .unwrap(),
        );
        let blob_id = vec![0x31; 20];
        let record = BlobRecord {
            blob_id: blob_id.clone(),
            content_size: 4096,
            inline_content: None,
            primary_location: Some("gs://interior-range-bucket".to_string()),
            replicated_locations: vec!["gs://interior-range-bucket".to_string()],
        };

        // Truncated object (2048 bytes) still covers interior range [64, 192), yet reported size
        // disagrees with `record.content_size` (4096).
        stub.put_raw(
            "interior-range-bucket",
            &blob_id,
            Bytes::from(vec![0xaa; 2048]),
            None,
        );
        assert!(matches!(
            store
                .get_blob_range_with_record(&record, 64, Some(128))
                .await,
            Err(StoreError::Corruption(_))
        ));
        assert!(matches!(
            store
                .clone()
                .get_blob_range_stream(record.clone(), 64, Some(128))
                .await,
            Err(StoreError::Corruption(_))
        ));

        // Oversized object (5000 bytes) on an interior range.
        stub.put_raw(
            "interior-range-bucket",
            &blob_id,
            Bytes::from(vec![0xbb; 5000]),
            None,
        );
        assert!(matches!(
            store
                .get_blob_range_with_record(&record, 64, Some(128))
                .await,
            Err(StoreError::Corruption(_))
        ));
        assert!(matches!(
            store
                .clone()
                .get_blob_range_stream(record.clone(), 64, Some(128))
                .await,
            Err(StoreError::Corruption(_))
        ));

        // Negative reported size fails closed synchronously.
        stub.put_raw(
            "interior-range-bucket",
            &blob_id,
            Bytes::from(vec![0xcc; 4096]),
            Some(-1),
        );
        assert!(matches!(
            store
                .get_blob_range_with_record(&record, 64, Some(128))
                .await,
            Err(StoreError::Corruption(_))
        ));
        assert!(matches!(
            store
                .clone()
                .get_blob_range_stream(record.clone(), 64, Some(128))
                .await,
            Err(StoreError::Corruption(_))
        ));

        // Omitted `x-goog-stored-content-length` (`reported_size == 0`) remains supported for
        // healthy objects on both ranged and streaming reads.
        stub.put_raw(
            "interior-range-bucket",
            &blob_id,
            Bytes::from(vec![0xdd; 4096]),
            Some(0),
        );
        assert_eq!(
            store
                .get_blob_range_with_record(&record, 64, Some(128))
                .await
                .unwrap(),
            Some(Bytes::from(vec![0xdd; 128]))
        );
        let rx = store
            .clone()
            .get_blob_range_stream(record, 64, Some(128))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(drain_rx(rx).await.unwrap(), Bytes::from(vec![0xdd; 128]));
    }

    #[tokio::test]
    async fn stream_validates_first_chunk_synchronously_and_drains_remaining_chunks() {
        let stub = Arc::new(TestGcsStub::default());
        let store = Arc::new(
            GcsBlobStore::from_storage(
                "gs://chunk-stream-bucket",
                Storage::<TestGcsStub>::from_stub(stub.clone()),
            )
            .unwrap(),
        );
        let blob_id = vec![0x32; 20];
        let record = BlobRecord {
            blob_id: blob_id.clone(),
            content_size: 10,
            inline_content: None,
            primary_location: Some("gs://chunk-stream-bucket".to_string()),
            replicated_locations: vec!["gs://chunk-stream-bucket".to_string()],
        };

        // 0-byte truncated body with `reported_size == 0` fails synchronously before spawning.
        stub.put_chunks("chunk-stream-bucket", &blob_id, 0, vec![]);
        assert!(matches!(
            store
                .clone()
                .get_blob_range_stream(record.clone(), 0, None)
                .await,
            Err(StoreError::Corruption(_))
        ));

        // Oversized first chunk with `reported_size == 0` fails synchronously before spawning.
        stub.put_chunks(
            "chunk-stream-bucket",
            &blob_id,
            0,
            vec![Ok(Bytes::from(vec![0x11; 11]))],
        );
        assert!(matches!(
            store
                .clone()
                .get_blob_range_stream(record.clone(), 0, None)
                .await,
            Err(StoreError::Corruption(_))
        ));

        // Immediate I/O error on first chunk maps to `Unavailable` synchronously.
        stub.put_chunks(
            "chunk-stream-bucket",
            &blob_id,
            0,
            vec![Err("connection reset".to_string())],
        );
        assert!(matches!(
            store
                .clone()
                .get_blob_range_stream(record.clone(), 0, None)
                .await,
            Err(StoreError::Unavailable(_))
        ));

        // Leading empty chunks are skipped; remaining chunks stream and validate total.
        stub.put_chunks(
            "chunk-stream-bucket",
            &blob_id,
            0,
            vec![
                Ok(Bytes::new()),
                Ok(Bytes::from_static(b"hello")),
                Ok(Bytes::new()),
                Ok(Bytes::from_static(b"world")),
            ],
        );
        let rx = store
            .clone()
            .get_blob_range_stream(record.clone(), 0, None)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            drain_rx(rx).await.unwrap(),
            Bytes::from_static(b"helloworld")
        );

        // Mid-stream trailing bytes after `expected_len` are still caught when draining to None.
        stub.put_chunks(
            "chunk-stream-bucket",
            &blob_id,
            0,
            vec![
                Ok(Bytes::from_static(b"helloworld")),
                Ok(Bytes::from_static(b"!")),
            ],
        );
        let rx = store
            .clone()
            .get_blob_range_stream(record.clone(), 0, None)
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(drain_rx(rx).await, Err(StoreError::Corruption(_))));

        // Mid-stream truncation with `reported_size == 0` surfaces as Corruption.
        stub.put_chunks(
            "chunk-stream-bucket",
            &blob_id,
            0,
            vec![Ok(Bytes::from_static(b"short"))],
        );
        let rx = store
            .clone()
            .get_blob_range_stream(record, 0, None)
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(drain_rx(rx).await, Err(StoreError::Corruption(_))));
    }

    #[tokio::test]
    async fn replicated_large_gcs_stream_and_interior_range_fail_over_on_local_corruption() {
        let local_stub = Arc::new(TestGcsStub::default());
        let peer_stub = Arc::new(TestGcsStub::default());
        let local_gcs: Arc<dyn BlobStore> = Arc::new(
            GcsBlobStore::from_storage(
                "gs://repl-corrupt-local",
                Storage::<TestGcsStub>::from_stub(local_stub.clone()),
            )
            .unwrap(),
        );
        let peer_gcs: Arc<dyn BlobStore> = Arc::new(
            GcsBlobStore::from_storage(
                "gs://repl-corrupt-peer",
                Storage::<TestGcsStub>::from_stub(peer_stub.clone()),
            )
            .unwrap(),
        );
        let metadata: Arc<dyn MetadataStore> = Arc::new(MemoryMetadataStore::new());
        metadata.register_repo("failover-repo", None).await.unwrap();

        let repl = Arc::new(ReplicatedBlobStore::new(
            local_gcs,
            vec![peer_gcs],
            metadata.clone(),
            ReplicatedBlobStoreConfig::default(),
        ));
        let composite = CompositeStore::new(metadata.clone(), repl.clone());

        let blob_id = vec![0x44; 20];
        let large_len = (SMALL_BLOB_MAX_BYTES as usize) + 64 * 1024;
        let healthy_bytes = Bytes::from(
            (0..large_len)
                .map(|i| ((i * 31) & 0xff) as u8)
                .collect::<Vec<_>>(),
        );
        peer_stub.put_raw("repl-corrupt-peer", &blob_id, healthy_bytes.clone(), None);

        metadata
            .put_blob_record(
                "failover-repo",
                &BlobRecord {
                    blob_id: blob_id.clone(),
                    content_size: large_len as u64,
                    inline_content: None,
                    primary_location: Some("gs://repl-corrupt-peer".to_string()),
                    replicated_locations: vec![
                        "gs://repl-corrupt-local".to_string(),
                        "gs://repl-corrupt-peer".to_string(),
                    ],
                },
            )
            .await
            .unwrap();

        let mut expected_fallbacks = 0u64;

        // Truncated non-empty, 0-byte, and oversized local objects all fail over to the
        // healthy peer on full streaming reads.
        for (label, corrupt_bytes, reported_override) in [
            (
                "truncated non-empty",
                Bytes::from(vec![0x99; 256 * 1024]),
                None,
            ),
            ("zero-byte truncated", Bytes::new(), Some(0)),
            (
                "oversized reported",
                Bytes::from(vec![0x99; large_len + 1]),
                None,
            ),
            (
                "oversized omitted header",
                Bytes::from(vec![0x99; large_len + 1]),
                Some(0),
            ),
            ("negative reported size", healthy_bytes.clone(), Some(-5)),
        ] {
            local_stub.put_raw(
                "repl-corrupt-local",
                &blob_id,
                corrupt_bytes,
                reported_override,
            );
            let rx = composite
                .get_file_range_stream("failover-repo", &blob_id, 0, None)
                .await
                .unwrap_or_else(|e| panic!("{label}: expected peer failover, got error: {e}"));
            let got = drain_rx(rx).await.unwrap();
            assert_eq!(got, healthy_bytes, "{label}: streamed bytes mismatch");
            expected_fallbacks += 1;
            assert_eq!(
                repl.stats().local_hits.load(Ordering::Relaxed),
                0,
                "{label}: corrupt local must not count as local_hit"
            );
            assert_eq!(
                repl.stats().origin_fallbacks.load(Ordering::Relaxed),
                expected_fallbacks,
                "{label}: expected origin fallback increment"
            );
        }

        // Interior ranged stream and `get_file_range` on truncated (512 KiB) and oversized
        // local objects both detect `reported_size` mismatch and fail over to the peer.
        let interior_offset = 1024u64;
        let interior_len = 4096u64;
        let expected_interior = healthy_bytes
            .slice(interior_offset as usize..(interior_offset + interior_len) as usize);
        for (label, corrupt_bytes) in [
            ("interior truncated", Bytes::from(vec![0x88; 512 * 1024])),
            ("interior oversized", Bytes::from(vec![0x88; large_len + 1])),
        ] {
            local_stub.put_raw("repl-corrupt-local", &blob_id, corrupt_bytes, None);

            let rx = composite
                .get_file_range_stream(
                    "failover-repo",
                    &blob_id,
                    interior_offset,
                    Some(interior_len),
                )
                .await
                .unwrap_or_else(|e| panic!("{label} stream: expected peer failover, got {e}"));
            assert_eq!(drain_rx(rx).await.unwrap(), expected_interior);
            expected_fallbacks += 1;

            let got_range = composite
                .get_file_range(
                    "failover-repo",
                    &blob_id,
                    interior_offset,
                    Some(interior_len),
                )
                .await
                .unwrap_or_else(|e| panic!("{label} range: expected peer failover, got {e}"));
            assert_eq!(got_range, expected_interior);
            expected_fallbacks += 1;

            assert_eq!(repl.stats().local_hits.load(Ordering::Relaxed), 0);
            assert_eq!(
                repl.stats().origin_fallbacks.load(Ordering::Relaxed),
                expected_fallbacks
            );
        }

        // First-chunk transient stream I/O error fails over synchronously to healthy peer.
        local_stub.put_chunks(
            "repl-corrupt-local",
            &blob_id,
            large_len as i64,
            vec![Err("transient socket reset".to_string())],
        );
        let rx = composite
            .get_file_range_stream("failover-repo", &blob_id, 0, None)
            .await
            .unwrap();
        assert_eq!(drain_rx(rx).await.unwrap(), healthy_bytes);
        expected_fallbacks += 1;
        assert_eq!(repl.stats().local_hits.load(Ordering::Relaxed), 0);
        assert_eq!(
            repl.stats().origin_fallbacks.load(Ordering::Relaxed),
            expected_fallbacks
        );

        // Corrupt local reads must never trigger background read-repair overwrites.
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert_eq!(local_stub.write_calls.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn read_full_and_range_checked_bail_early_on_oversized_chunks_without_polling_rest() {
        let stub = Arc::new(TestGcsStub::default());
        let store = GcsBlobStore::from_storage(
            "gs://early-bailout-bucket",
            Storage::<TestGcsStub>::from_stub(stub.clone()),
        )
        .unwrap();
        let blob_id = vec![0x45; 20];
        let record = BlobRecord {
            blob_id: blob_id.clone(),
            content_size: 10,
            inline_content: None,
            primary_location: Some("gs://early-bailout-bucket".to_string()),
            replicated_locations: vec!["gs://early-bailout-bucket".to_string()],
        };

        // Multi-chunk oversized body with omitted `x-goog-stored-content-length` (`reported_size == 0`)
        // fails on the overflowing chunk without polling subsequent chunks.
        stub.chunks_polled.store(0, Ordering::SeqCst);
        stub.put_chunks(
            "early-bailout-bucket",
            &blob_id,
            0,
            vec![
                Ok(Bytes::from_static(b"123456")),
                Ok(Bytes::from_static(b"78901")),
                Err("sentinel chunk must never be polled".to_string()),
                Ok(Bytes::from_static(b"trailing garbage")),
            ],
        );
        assert!(matches!(
            store.get_blob_range_with_record(&record, 0, None).await,
            Err(StoreError::Corruption(_))
        ));
        assert_eq!(stub.chunks_polled.load(Ordering::SeqCst), 2);

        // Exact-size chunks followed by a 1-byte trailing chunk bails before polling the sentinel.
        stub.chunks_polled.store(0, Ordering::SeqCst);
        stub.put_chunks(
            "early-bailout-bucket",
            &blob_id,
            0,
            vec![
                Ok(Bytes::from_static(b"123456")),
                Ok(Bytes::from_static(b"7890")),
                Ok(Bytes::from_static(b"!")),
                Err("sentinel chunk must never be polled".to_string()),
            ],
        );
        assert!(matches!(
            store.get_blob_range_with_record(&record, 0, None).await,
            Err(StoreError::Corruption(_))
        ));
        assert_eq!(stub.chunks_polled.load(Ordering::SeqCst), 3);

        // Single oversized chunk bails immediately without polling subsequent chunks.
        stub.chunks_polled.store(0, Ordering::SeqCst);
        stub.put_chunks(
            "early-bailout-bucket",
            &blob_id,
            0,
            vec![
                Ok(Bytes::from_static(b"0123456789!")),
                Err("sentinel chunk must never be polled".to_string()),
            ],
        );
        assert!(matches!(
            store.get_blob_range_with_record(&record, 0, None).await,
            Err(StoreError::Corruption(_))
        ));
        assert_eq!(stub.chunks_polled.load(Ordering::SeqCst), 1);

        // Truncated multi-chunk body with omitted header returns Corruption.
        stub.chunks_polled.store(0, Ordering::SeqCst);
        stub.put_chunks(
            "early-bailout-bucket",
            &blob_id,
            0,
            vec![
                Ok(Bytes::from_static(b"1234")),
                Ok(Bytes::from_static(b"56")),
            ],
        );
        assert!(matches!(
            store.get_blob_range_with_record(&record, 0, None).await,
            Err(StoreError::Corruption(_))
        ));

        // Exact-size multi-chunk body (including empty chunks) succeeds.
        stub.chunks_polled.store(0, Ordering::SeqCst);
        stub.put_chunks(
            "early-bailout-bucket",
            &blob_id,
            0,
            vec![
                Ok(Bytes::new()),
                Ok(Bytes::from_static(b"hello")),
                Ok(Bytes::new()),
                Ok(Bytes::from_static(b"world")),
                Ok(Bytes::new()),
            ],
        );
        assert_eq!(
            store
                .get_blob_range_with_record(&record, 0, None)
                .await
                .unwrap(),
            Some(Bytes::from_static(b"helloworld"))
        );

        // Ranged record-checked read also bails early if an oversized response exceeds the span.
        stub.chunks_polled.store(0, Ordering::SeqCst);
        stub.put_chunks(
            "early-bailout-bucket",
            &blob_id,
            0,
            vec![
                Ok(Bytes::from_static(b"ab")),
                Ok(Bytes::from_static(b"cdef")),
                Err("sentinel chunk must never be polled".to_string()),
            ],
        );
        assert!(matches!(
            store.get_blob_range_with_record(&record, 2, Some(5)).await,
            Err(StoreError::Corruption(_))
        ));
        assert_eq!(stub.chunks_polled.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn replicated_full_read_propagates_record_detects_local_corruption_early_and_fails_over()
    {
        let local_stub = Arc::new(TestGcsStub::default());
        let peer_stub = Arc::new(TestGcsStub::default());
        let local_gcs: Arc<dyn BlobStore> = Arc::new(
            GcsBlobStore::from_storage(
                "gs://repl-full-local",
                Storage::<TestGcsStub>::from_stub(local_stub.clone()),
            )
            .unwrap(),
        );
        let peer_gcs: Arc<dyn BlobStore> = Arc::new(
            GcsBlobStore::from_storage(
                "gs://repl-full-peer",
                Storage::<TestGcsStub>::from_stub(peer_stub.clone()),
            )
            .unwrap(),
        );
        let metadata: Arc<dyn MetadataStore> = Arc::new(MemoryMetadataStore::new());
        metadata
            .register_repo("full-failover-repo", None)
            .await
            .unwrap();

        let repl = Arc::new(ReplicatedBlobStore::new(
            local_gcs.clone(),
            vec![peer_gcs.clone()],
            metadata.clone(),
            ReplicatedBlobStoreConfig {
                cache_capacity_bytes: 0,
                ..ReplicatedBlobStoreConfig::default()
            },
        ));

        let blob_id = vec![0x46; 20];
        let healthy_bytes = Bytes::from_static(b"healthy-16-bytes");
        peer_stub.put_raw("repl-full-peer", &blob_id, healthy_bytes.clone(), None);
        let record = BlobRecord {
            blob_id: blob_id.clone(),
            content_size: healthy_bytes.len() as u64,
            inline_content: None,
            primary_location: Some("gs://repl-full-peer".to_string()),
            replicated_locations: vec![
                "gs://repl-full-local".to_string(),
                "gs://repl-full-peer".to_string(),
            ],
        };
        metadata
            .put_blob_record("full-failover-repo", &record)
            .await
            .unwrap();

        let mut expected_fallbacks = 0u64;

        // Mismatched or negative `reported_size` on `ReadSpan::Full` fails synchronously in
        // `GcsBlobStore` before polling a single body chunk, proving `known_record` propagated.
        for (label, bad_reported_size) in [
            ("oversized reported_size", 4096i64),
            ("truncated reported_size", 4i64),
            ("negative reported_size", -1i64),
        ] {
            local_stub.chunks_polled.store(0, Ordering::SeqCst);
            local_stub.put_chunks(
                "repl-full-local",
                &blob_id,
                bad_reported_size,
                vec![Err(
                    "body chunk must never be polled when reported_size mismatches".to_string(),
                )],
            );
            let got = repl
                .get_blob_range_with_record(&record, 0, None)
                .await
                .unwrap_or_else(|e| panic!("{label}: expected peer failover, got {e}"))
                .expect("peer blob must exist");
            assert_eq!(got, healthy_bytes, "{label}: returned bytes mismatch");
            assert_eq!(
                local_stub.chunks_polled.load(Ordering::SeqCst),
                0,
                "{label}: local body must not be polled when reported_size mismatches"
            );
            expected_fallbacks += 1;
            assert_eq!(repl.stats().local_hits.load(Ordering::Relaxed), 0);
            assert_eq!(
                repl.stats().origin_fallbacks.load(Ordering::Relaxed),
                expected_fallbacks
            );
        }

        // Oversized multi-chunk local body with omitted header (`reported_size == 0`) bails early
        // without polling remaining chunks and fails over to the healthy peer on both full reads
        // and cacheable small-blob partial reads (which also use `ReadSpan::Full`).
        let cached_repl = Arc::new(ReplicatedBlobStore::new(
            local_gcs.clone(),
            vec![peer_gcs.clone()],
            metadata.clone(),
            ReplicatedBlobStoreConfig {
                cache_capacity_bytes: 64 * 1024 * 1024,
                ..ReplicatedBlobStoreConfig::default()
            },
        ));
        let composite = CompositeStore::new(metadata.clone(), cached_repl.clone());

        local_stub.chunks_polled.store(0, Ordering::SeqCst);
        local_stub.put_chunks(
            "repl-full-local",
            &blob_id,
            0,
            vec![
                Ok(Bytes::from_static(b"12345678")),
                Ok(Bytes::from_static(b"901234567")),
                Err("sentinel chunk must never be polled".to_string()),
            ],
        );
        let got_uncached = repl
            .get_blob_range_with_record(&record, 0, None)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(got_uncached, healthy_bytes);
        assert_eq!(local_stub.chunks_polled.load(Ordering::SeqCst), 2);
        expected_fallbacks += 1;
        assert_eq!(repl.stats().local_hits.load(Ordering::Relaxed), 0);
        assert_eq!(
            repl.stats().origin_fallbacks.load(Ordering::Relaxed),
            expected_fallbacks
        );

        local_stub.chunks_polled.store(0, Ordering::SeqCst);
        let got_slice = composite
            .get_file_range("full-failover-repo", &blob_id, 8, Some(2))
            .await
            .unwrap();
        assert_eq!(got_slice, Bytes::from_static(b"16"));
        assert_eq!(local_stub.chunks_polled.load(Ordering::SeqCst), 2);
        assert_eq!(cached_repl.stats().local_hits.load(Ordering::Relaxed), 0);
        assert_eq!(
            cached_repl.stats().origin_fallbacks.load(Ordering::Relaxed),
            1
        );

        // Non-inline 0-byte blob with corrupt oversized local object fails closed on chunk 1
        // without polling the sentinel and fails over to healthy 0-byte peer.
        let zero_id = vec![0x47; 20];
        let zero_rec = BlobRecord {
            blob_id: zero_id.clone(),
            content_size: 0,
            inline_content: None,
            primary_location: Some("gs://repl-full-peer".to_string()),
            replicated_locations: vec![
                "gs://repl-full-local".to_string(),
                "gs://repl-full-peer".to_string(),
            ],
        };
        peer_stub.put_raw("repl-full-peer", &zero_id, Bytes::new(), Some(0));
        local_stub.chunks_polled.store(0, Ordering::SeqCst);
        local_stub.put_chunks(
            "repl-full-local",
            &zero_id,
            0,
            vec![
                Ok(Bytes::from_static(b"x")),
                Err("sentinel chunk must never be polled".to_string()),
            ],
        );
        assert_eq!(
            repl.get_blob_range_with_record(&zero_rec, 0, None)
                .await
                .unwrap(),
            Some(Bytes::new())
        );
        assert_eq!(local_stub.chunks_polled.load(Ordering::SeqCst), 1);

        // Corrupt local reads must never spawn read-repair writes.
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert_eq!(local_stub.write_calls.load(Ordering::SeqCst), 0);

        // Solo store (no healthy peer) returns Corruption immediately with early bailout,
        // zero retries, zero local_hits, and zero cache insertions.
        let solo_stub = Arc::new(TestGcsStub::default());
        let solo_gcs: Arc<dyn BlobStore> = Arc::new(
            GcsBlobStore::from_storage(
                "gs://repl-full-solo",
                Storage::<TestGcsStub>::from_stub(solo_stub.clone()),
            )
            .unwrap(),
        );
        let solo_repl = ReplicatedBlobStore::new(
            solo_gcs,
            vec![],
            metadata,
            ReplicatedBlobStoreConfig {
                cache_capacity_bytes: 64 * 1024,
                replication_retry_budget: Duration::from_millis(150),
                initial_retry_backoff: Duration::from_millis(10),
                async_write_fanout: false,
                ..ReplicatedBlobStoreConfig::default()
            },
        );
        let solo_rec = BlobRecord {
            blob_id: blob_id.clone(),
            content_size: healthy_bytes.len() as u64,
            inline_content: None,
            primary_location: Some("gs://repl-full-solo".to_string()),
            replicated_locations: vec!["gs://repl-full-solo".to_string()],
        };
        solo_stub.put_chunks(
            "repl-full-solo",
            &blob_id,
            0,
            vec![
                Ok(Bytes::from_static(b"12345678")),
                Ok(Bytes::from_static(b"901234567")),
                Err("sentinel chunk must never be polled".to_string()),
            ],
        );
        assert!(matches!(
            solo_repl
                .get_blob_range_with_record(&solo_rec, 0, None)
                .await,
            Err(StoreError::Corruption(_))
        ));
        assert_eq!(solo_stub.chunks_polled.load(Ordering::SeqCst), 2);
        assert_eq!(solo_repl.stats().local_hits.load(Ordering::Relaxed), 0);
        assert_eq!(
            solo_repl
                .stats()
                .visibility_lag_retries
                .load(Ordering::Relaxed),
            0
        );
        assert_eq!(solo_stub.write_calls.load(Ordering::SeqCst), 0);

        // Confirm corrupt local read did not poison the cache: replacing with healthy bytes
        // hits local directly (`cache_hits == 0`, `local_hits == 1`).
        solo_stub.put_raw("repl-full-solo", &blob_id, healthy_bytes.clone(), None);
        assert_eq!(
            solo_repl
                .get_blob_range_with_record(&solo_rec, 0, None)
                .await
                .unwrap(),
            Some(healthy_bytes)
        );
        assert_eq!(solo_repl.stats().cache_hits.load(Ordering::Relaxed), 0);
        assert_eq!(solo_repl.stats().local_hits.load(Ordering::Relaxed), 1);
    }
}

#[test]
fn retry_and_resume_policies_never_retry_429_or_resource_exhausted() {
    use google_cloud_gax::retry_state::RetryState;
    use google_cloud_storage::read_resume_policy::ResumeQuery;

    let retry = NoResourceExhaustedRetryPolicy;
    let resume = NoResourceExhaustedReadResumePolicy;

    let make_http_429 =
        || GaxError::http(429, Default::default(), Bytes::from_static(b"rate limit"));
    let make_rpc_429 =
        || GaxError::service(RpcStatus::default().set_code(RpcCode::ResourceExhausted));
    let make_http_503 =
        || GaxError::http(503, Default::default(), Bytes::from_static(b"unavailable"));
    let make_rpc_unavail =
        || GaxError::service(RpcStatus::default().set_code(RpcCode::Unavailable));

    for idempotent in [true, false] {
        let state = RetryState::new(idempotent);
        assert!(retry.on_error(&state, make_http_429()).is_permanent());
        assert!(retry.on_error(&state, make_rpc_429()).is_permanent());
    }
    assert!(
        retry
            .on_error(&RetryState::new(true), make_http_503())
            .is_continue()
    );
    assert!(
        retry
            .on_error(&RetryState::new(true), make_rpc_unavail())
            .is_continue()
    );

    let q = ResumeQuery::new(0);
    assert!(resume.on_error(&q, make_http_429()).is_permanent());
    assert!(resume.on_error(&q, make_rpc_429()).is_permanent());
    assert!(resume.on_error(&q, make_rpc_unavail()).is_continue());
    assert!(resume.on_error(&q, GaxError::io("reset")).is_continue());

    let bounded_resume =
        NoResourceExhaustedReadResumePolicy.with_attempt_limit(MAX_READ_RESUME_ATTEMPTS);
    assert!(
        bounded_resume
            .on_error(
                &ResumeQuery::new(MAX_READ_RESUME_ATTEMPTS - 1),
                GaxError::io("reset")
            )
            .is_continue()
    );
    assert!(
        bounded_resume
            .on_error(
                &ResumeQuery::new(MAX_READ_RESUME_ATTEMPTS),
                GaxError::io("reset")
            )
            .is_exhausted()
    );
    assert!(
        bounded_resume
            .on_error(&ResumeQuery::new(1), make_http_429())
            .is_permanent()
    );
}

#[test]
fn resolve_gcs_connect_config_uses_explicit_emulator_flag_without_env() {
    let default_cfg = GcsConnectConfig {
        bucket: "my-bucket".to_string(),
        endpoint: None,
        emulator: false,
        disable_read_retries: false,
    };
    let resolved = resolve_gcs_connect_config(&default_cfg).unwrap();
    assert_eq!(resolved.endpoint, None);

    let remote_http_denied = GcsConnectConfig {
        bucket: "my-bucket".to_string(),
        endpoint: Some("http://gcs-emulator:4443".to_string()),
        emulator: false,
        disable_read_retries: false,
    };
    assert!(matches!(
        remote_http_denied.validate(),
        Err(StoreError::InvalidArgument(_))
    ));

    let remote_http_emulator = GcsConnectConfig {
        bucket: "my-bucket".to_string(),
        endpoint: Some("http://gcs-emulator:4443".to_string()),
        emulator: true,
        disable_read_retries: true,
    };
    let resolved_emu = resolve_gcs_connect_config(&remote_http_emulator).unwrap();
    assert_eq!(
        resolved_emu.endpoint.as_ref().map(|e| e.url.as_str()),
        Some("http://gcs-emulator:4443")
    );
}

async fn read_http_request_head_and_drain_body(
    stream: &mut tokio::net::TcpStream,
) -> Option<(String, Vec<(String, String)>)> {
    use tokio::io::AsyncReadExt;

    let mut raw = Vec::new();
    let mut chunk = [0u8; 4096];
    let header_end = loop {
        let n = stream.read(&mut chunk).await.ok()?;
        if n == 0 {
            return None;
        }
        raw.extend_from_slice(&chunk[..n]);
        if let Some(pos) = raw.windows(4).position(|w| w == b"\r\n\r\n") {
            break pos + 4;
        }
    };
    let head_str = String::from_utf8_lossy(&raw[..header_end]).into_owned();
    let mut lines = head_str.lines();
    let request_line = lines.next()?.to_string();
    let mut headers = Vec::new();
    let mut content_length: Option<usize> = None;
    let mut is_chunked = false;
    for line in lines {
        if let Some((k, v)) = line.split_once(':') {
            let key = k.trim().to_ascii_lowercase();
            let val = v.trim().to_string();
            if key == "content-length" {
                content_length = val.parse::<usize>().ok();
            } else if key == "transfer-encoding" && val.to_ascii_lowercase().contains("chunked") {
                is_chunked = true;
            }
            headers.push((key, val));
        }
    }

    let mut body = raw.split_off(header_end);
    if let Some(expected_len) = content_length {
        while body.len() < expected_len {
            let n = stream.read(&mut chunk).await.ok()?;
            if n == 0 {
                break;
            }
            body.extend_from_slice(&chunk[..n]);
        }
    } else if is_chunked {
        let mut cursor = 0usize;
        loop {
            let line_end = loop {
                if let Some(pos) = body[cursor..].windows(2).position(|w| w == b"\r\n") {
                    break cursor + pos;
                }
                let n = stream.read(&mut chunk).await.ok()?;
                if n == 0 {
                    return Some((request_line, headers));
                }
                body.extend_from_slice(&chunk[..n]);
            };
            let size_hex = String::from_utf8_lossy(&body[cursor..line_end]);
            let size_hex = size_hex.split(';').next().unwrap_or("").trim();
            let chunk_size = usize::from_str_radix(size_hex, 16).unwrap_or(0);
            cursor = line_end + 2;
            if chunk_size == 0 {
                // Drain trailing CRLF (or trailer headers ending with CRLF).
                while !body[cursor..].ends_with(b"\r\n") {
                    let n = stream.read(&mut chunk).await.ok()?;
                    if n == 0 {
                        break;
                    }
                    body.extend_from_slice(&chunk[..n]);
                }
                break;
            }
            let needed = cursor + chunk_size + 2;
            while body.len() < needed {
                let n = stream.read(&mut chunk).await.ok()?;
                if n == 0 {
                    return Some((request_line, headers));
                }
                body.extend_from_slice(&chunk[..n]);
            }
            cursor = needed;
        }
    }

    Some((request_line, headers))
}

#[tokio::test]
async fn gcs_blob_store_connect_never_retries_429_and_honors_disable_read_retries() {
    use std::io::Write as _;
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::io::AsyncWriteExt;

    use crate::store::replicatedblob::SMALL_BLOB_MAX_BYTES;
    use crate::store::{
        BlobRecord, BlobStore, MemoryBlobStore, MemoryMetadataStore, MetadataStore,
        ReplicatedBlobStore, ReplicatedBlobStoreConfig,
    };

    #[derive(Clone)]
    enum GetMode {
        Status(u16),
        /// Sends HTTP 200 with full `Content-Length` and `x-goog-generation: 4242`, writes
        /// `cut_at` bytes then drops the connection; serves the remainder as HTTP 206 on
        /// resumed `Range` requests (or fails the resume request with `resume_error_status`).
        TruncateThenResume {
            payload: Bytes,
            cut_at: usize,
            resume_error_status: Option<u16>,
        },
    }

    #[derive(Clone)]
    enum UploadMode {
        /// Fails the first `fail_count` attempts with `status`, then succeeds with HTTP 200.
        FailThenSucceed { fail_count: usize, status: u16 },
        /// Always fails with `status`.
        AlwaysStatus(u16),
    }

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let get_calls = Arc::new(AtomicUsize::new(0));
    let upload_calls = Arc::new(AtomicUsize::new(0));
    let resume_requests_seen = Arc::new(AtomicUsize::new(0));
    let get_mode = Arc::new(Mutex::new(GetMode::Status(429)));
    let upload_mode = Arc::new(Mutex::new(UploadMode::AlwaysStatus(429)));
    let upload_attempt = Arc::new(AtomicUsize::new(0));

    let get_calls_bg = Arc::clone(&get_calls);
    let upload_calls_bg = Arc::clone(&upload_calls);
    let resume_seen_bg = Arc::clone(&resume_requests_seen);
    let get_mode_bg = Arc::clone(&get_mode);
    let upload_mode_bg = Arc::clone(&upload_mode);
    let upload_attempt_bg = Arc::clone(&upload_attempt);
    let server = tokio::spawn(async move {
        let http_error_resp = |code: u16| -> Vec<u8> {
            let reason = match code {
                429 => "Too Many Requests",
                503 => "Service Unavailable",
                _ => "Error",
            };
            let body = format!("{{\"error\":{{\"code\":{code},\"message\":\"{reason}\"}}}}");
            format!(
                "HTTP/1.1 {code} {reason}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            )
            .into_bytes()
        };

        loop {
            let Ok((mut stream, _)) = listener.accept().await else {
                break;
            };
            let get_calls = Arc::clone(&get_calls_bg);
            let upload_calls = Arc::clone(&upload_calls_bg);
            let resume_seen = Arc::clone(&resume_seen_bg);
            let get_mode = Arc::clone(&get_mode_bg);
            let upload_mode = Arc::clone(&upload_mode_bg);
            let upload_attempt = Arc::clone(&upload_attempt_bg);
            tokio::spawn(async move {
                let Some((req_line, headers)) =
                    read_http_request_head_and_drain_body(&mut stream).await
                else {
                    return;
                };
                if req_line.starts_with("POST /storage/v1/b") {
                    let _ = stream
                        .write_all(
                            b"HTTP/1.0 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}",
                        )
                        .await;
                    let _ = stream.shutdown().await;
                    return;
                }
                if req_line.starts_with("POST /upload/storage/v1/b/") {
                    upload_calls.fetch_add(1, Ordering::SeqCst);
                    let attempt = upload_attempt.fetch_add(1, Ordering::SeqCst);
                    let mode = upload_mode.lock().unwrap().clone();
                    let resp = match mode {
                        UploadMode::AlwaysStatus(code) => http_error_resp(code),
                        UploadMode::FailThenSucceed { fail_count, status }
                            if attempt < fail_count =>
                        {
                            http_error_resp(status)
                        }
                        UploadMode::FailThenSucceed { .. } => {
                            let body =
                                r#"{"name":"obj","bucket":"retry-policy-test","generation":"1"}"#;
                            format!(
                                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                                body.len()
                            )
                            .into_bytes()
                        }
                    };
                    let _ = stream.write_all(&resp).await;
                    let _ = stream.shutdown().await;
                    return;
                }

                get_calls.fetch_add(1, Ordering::SeqCst);
                let mode = get_mode.lock().unwrap().clone();
                match mode {
                    GetMode::Status(code) => {
                        let _ = stream.write_all(&http_error_resp(code)).await;
                        let _ = stream.shutdown().await;
                    }
                    GetMode::TruncateThenResume {
                        payload,
                        cut_at,
                        resume_error_status,
                    } => {
                        let range_hdr = headers
                            .iter()
                            .find(|(k, _)| k == "range")
                            .map(|(_, v)| v.as_str());
                        if let Some(range) = range_hdr
                            && req_line.contains("generation=4242")
                        {
                            resume_seen.fetch_add(1, Ordering::SeqCst);
                            if let Some(code) = resume_error_status {
                                let _ = stream.write_all(&http_error_resp(code)).await;
                                let _ = stream.shutdown().await;
                                return;
                            }
                            let spec = range.strip_prefix("bytes=").unwrap_or("0-0");
                            let (start_s, end_s) = spec.split_once('-').unwrap_or(("0", ""));
                            let start: usize = start_s.parse().unwrap_or(0);
                            let end: usize = if end_s.is_empty() {
                                payload.len().saturating_sub(1)
                            } else {
                                end_s
                                    .parse::<usize>()
                                    .unwrap_or(payload.len().saturating_sub(1))
                                    .min(payload.len().saturating_sub(1))
                            };
                            let slice = &payload[start..=end];
                            let head = format!(
                                "HTTP/1.1 206 Partial Content\r\nContent-Range: bytes {start}-{end}/{}\r\nContent-Length: {}\r\nx-goog-generation: 4242\r\nx-goog-stored-content-length: {}\r\nConnection: close\r\n\r\n",
                                payload.len(),
                                slice.len(),
                                payload.len()
                            );
                            let _ = stream.write_all(head.as_bytes()).await;
                            let _ = stream.write_all(slice).await;
                            let _ = stream.shutdown().await;
                        } else {
                            let head = format!(
                                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nx-goog-generation: 4242\r\nx-goog-stored-content-length: {}\r\nConnection: close\r\n\r\n",
                                payload.len(),
                                payload.len()
                            );
                            let _ = stream.write_all(head.as_bytes()).await;
                            let _ = stream.write_all(&payload[..cut_at]).await;
                            let _ = stream.flush().await;
                            // Drop connection prematurely after `cut_at` bytes to trigger mid-stream resume.
                            let _ = stream.shutdown().await;
                        }
                    }
                }
            });
        }
    });

    let endpoint = format!("http://{addr}");
    let blob_id = [0x42u8; 20];

    // 1. Standalone client (`disable_read_retries: false`): HTTP 429 fails on attempt 1 with
    // `StoreError::ResourceExhausted` (zero SDK retries).
    let standalone = GcsBlobStore::connect(&GcsConnectConfig {
        bucket: "retry-policy-test".to_string(),
        endpoint: Some(endpoint.clone()),
        emulator: true,
        disable_read_retries: false,
    })
    .await
    .unwrap();
    get_calls.store(0, Ordering::SeqCst);
    *get_mode.lock().unwrap() = GetMode::Status(429);
    let err = standalone.get_blob(&blob_id).await.unwrap_err();
    assert!(
        matches!(err, StoreError::ResourceExhausted(_)),
        "expected ResourceExhausted on HTTP 429, got {err:?}"
    );
    assert_eq!(
        get_calls.load(Ordering::SeqCst),
        1,
        "standalone GcsBlobStore must not retry HTTP 429"
    );

    // 2. Replicated-owned primary client (`disable_read_retries: true`):
    //    - Initial read/probe HTTP 503 fails in 1 attempt and fails over to peer immediately.
    //    - Initial read HTTP 429 fails in 1 attempt without failing over to peer.
    let primary_gcs = Arc::new(
        GcsBlobStore::connect(&GcsConnectConfig {
            bucket: "retry-policy-test".to_string(),
            endpoint: Some(endpoint),
            emulator: true,
            disable_read_retries: true,
        })
        .await
        .unwrap(),
    );
    let peer_mem = Arc::new(MemoryBlobStore::with_location("gs://healthy-peer"));
    let metadata: Arc<dyn MetadataStore> = Arc::new(MemoryMetadataStore::new());
    metadata.register_project("proj", None).await.unwrap();

    let small_payload = Bytes::from_static(b"served from healthy peer on primary 503");
    peer_mem
        .put_blob(&blob_id, small_payload.clone())
        .await
        .unwrap();
    let small_rec = BlobRecord {
        blob_id: blob_id.to_vec(),
        content_size: small_payload.len() as u64,
        inline_content: None,
        primary_location: Some("gs://healthy-peer".to_string()),
        replicated_locations: vec![
            "gs://retry-policy-test".to_string(),
            "gs://healthy-peer".to_string(),
        ],
    };
    metadata.put_blob_record("proj", &small_rec).await.unwrap();

    let large_id = vec![0x43u8; 20];
    let large_len = SMALL_BLOB_MAX_BYTES as usize + 64 * 1024;
    let large_payload: Bytes = (0..large_len)
        .map(|i| ((i * 29 + 7) & 0xff) as u8)
        .collect();
    peer_mem
        .put_blob(&large_id, large_payload.clone())
        .await
        .unwrap();
    let large_rec = BlobRecord {
        blob_id: large_id.clone(),
        content_size: large_len as u64,
        inline_content: None,
        primary_location: Some("gs://healthy-peer".to_string()),
        replicated_locations: vec![
            "gs://retry-policy-test".to_string(),
            "gs://healthy-peer".to_string(),
        ],
    };
    metadata.put_blob_record("proj", &large_rec).await.unwrap();

    let repl = Arc::new(ReplicatedBlobStore::new(
        primary_gcs.clone(),
        vec![peer_mem],
        metadata,
        ReplicatedBlobStoreConfig::default(),
    ));

    // Initial primary read 503 fails fast in 1 attempt and fails over to peer on get_blob,
    // get_blob_range_stream, and has_blob.
    *get_mode.lock().unwrap() = GetMode::Status(503);
    get_calls.store(0, Ordering::SeqCst);
    assert_eq!(repl.get_blob(&blob_id).await.unwrap(), Some(small_payload));
    assert_eq!(
        get_calls.load(Ordering::SeqCst),
        1,
        "disable_read_retries must fail initial primary get_blob 503 in 1 attempt before peer failover"
    );

    get_calls.store(0, Ordering::SeqCst);
    let mut rx = repl
        .clone()
        .get_blob_range_stream(large_rec.clone(), 0, None)
        .await
        .unwrap()
        .expect("stream should fail over to peer");
    let mut streamed = Vec::new();
    while let Some(item) = rx.recv().await {
        streamed.extend_from_slice(&item.unwrap());
    }
    assert_eq!(streamed.as_slice(), large_payload.as_ref());
    assert_eq!(
        get_calls.load(Ordering::SeqCst),
        1,
        "disable_read_retries must fail initial primary stream open 503 in 1 attempt"
    );

    get_calls.store(0, Ordering::SeqCst);
    assert!(repl.has_blob(&blob_id).await.unwrap());
    assert_eq!(
        get_calls.load(Ordering::SeqCst),
        1,
        "disable_read_retries must fail initial primary has_blob 503 in 1 attempt"
    );

    // Initial primary read 429 fails fast in 1 attempt with ResourceExhausted without failing over.
    *get_mode.lock().unwrap() = GetMode::Status(429);
    get_calls.store(0, Ordering::SeqCst);
    assert!(matches!(
        repl.get_blob(&blob_id).await,
        Err(StoreError::ResourceExhausted(_))
    ));
    assert_eq!(get_calls.load(Ordering::SeqCst), 1);

    // 3. Under `ReplicatedBlobStore` (`disable_read_retries: true`), primary `put_blob` and
    //    `put_blob_from_file` STILL retry transient HTTP 503 while NEVER retrying HTTP 429.
    upload_calls.store(0, Ordering::SeqCst);
    upload_attempt.store(0, Ordering::SeqCst);
    *upload_mode.lock().unwrap() = UploadMode::FailThenSucceed {
        fail_count: 1,
        status: 503,
    };
    repl.put_blob(&blob_id, Bytes::from_static(b"retried primary put_blob"))
        .await
        .expect("primary put_blob must survive transient HTTP 503 under ReplicatedBlobStore");
    assert_eq!(
        upload_calls.load(Ordering::SeqCst),
        2,
        "primary put_blob must retry transient HTTP 503 once and succeed"
    );

    let mut staged = tempfile::NamedTempFile::new().unwrap();
    let staged_bytes = b"retried primary put_blob_from_file payload";
    staged.write_all(staged_bytes).unwrap();
    staged.flush().unwrap();

    upload_calls.store(0, Ordering::SeqCst);
    upload_attempt.store(0, Ordering::SeqCst);
    *upload_mode.lock().unwrap() = UploadMode::FailThenSucceed {
        fail_count: 1,
        status: 503,
    };
    repl.put_blob_from_file(&blob_id, staged.path(), staged_bytes.len() as u64)
        .await
        .expect(
            "primary put_blob_from_file must survive transient HTTP 503 under ReplicatedBlobStore",
        );
    assert_eq!(
        upload_calls.load(Ordering::SeqCst),
        2,
        "primary put_blob_from_file must retry transient HTTP 503 once and succeed"
    );

    // Uploads never retry HTTP 429.
    upload_calls.store(0, Ordering::SeqCst);
    upload_attempt.store(0, Ordering::SeqCst);
    *upload_mode.lock().unwrap() = UploadMode::AlwaysStatus(429);
    assert!(matches!(
        repl.put_blob(&blob_id, Bytes::from_static(b"429 upload"))
            .await,
        Err(StoreError::ResourceExhausted(_))
    ));
    assert_eq!(
        upload_calls.load(Ordering::SeqCst),
        1,
        "primary put_blob must never retry HTTP 429"
    );
    upload_calls.store(0, Ordering::SeqCst);
    upload_attempt.store(0, Ordering::SeqCst);
    assert!(matches!(
        repl.put_blob_from_file(&blob_id, staged.path(), staged_bytes.len() as u64)
            .await,
        Err(StoreError::ResourceExhausted(_))
    ));
    assert_eq!(
        upload_calls.load(Ordering::SeqCst),
        1,
        "primary put_blob_from_file must never retry HTTP 429"
    );

    // 4. Mid-stream download resume still works on disconnect after bytes start streaming
    //    (both buffered `get_blob` and direct streaming `get_blob_range_stream`), and never
    //    retries HTTP 429 on resume.
    get_calls.store(0, Ordering::SeqCst);
    resume_requests_seen.store(0, Ordering::SeqCst);
    *get_mode.lock().unwrap() = GetMode::TruncateThenResume {
        payload: large_payload.clone(),
        cut_at: 256 * 1024,
        resume_error_status: None,
    };
    let local_hits_before = repl.stats().local_hits.load(Ordering::Relaxed);
    let origin_fallbacks_before = repl.stats().origin_fallbacks.load(Ordering::Relaxed);
    let resumed_full = repl
        .get_blob(&large_id)
        .await
        .unwrap()
        .expect("buffered primary get_blob must resume mid-stream");
    assert_eq!(
        resumed_full, large_payload,
        "mid-stream disconnect on buffered get_blob must resume transparently to complete payload"
    );
    assert_eq!(get_calls.load(Ordering::SeqCst), 2);
    assert_eq!(resume_requests_seen.load(Ordering::SeqCst), 1);
    assert_eq!(
        repl.stats().local_hits.load(Ordering::Relaxed),
        local_hits_before + 1,
        "buffered get_blob resume must be served from primary_gcs as a local hit"
    );
    assert_eq!(
        repl.stats().origin_fallbacks.load(Ordering::Relaxed),
        origin_fallbacks_before,
        "buffered get_blob resume must not fall back to peer_mem"
    );

    get_calls.store(0, Ordering::SeqCst);
    resume_requests_seen.store(0, Ordering::SeqCst);
    let mut resumed_rx = repl
        .clone()
        .get_blob_range_stream(large_rec.clone(), 0, None)
        .await
        .unwrap()
        .expect("primary stream must open and resume mid-stream");
    let mut resumed_bytes = Vec::new();
    while let Some(item) = resumed_rx.recv().await {
        resumed_bytes.extend_from_slice(&item.unwrap());
    }
    assert_eq!(
        resumed_bytes.as_slice(),
        large_payload.as_ref(),
        "mid-stream disconnect must resume transparently to complete payload"
    );
    assert_eq!(get_calls.load(Ordering::SeqCst), 2);
    assert_eq!(resume_requests_seen.load(Ordering::SeqCst), 1);

    // Resume GET receiving HTTP 429 fails immediately with ResourceExhausted (zero retries)
    // on both buffered `get_blob` and streaming `get_blob_range_stream`.
    get_calls.store(0, Ordering::SeqCst);
    resume_requests_seen.store(0, Ordering::SeqCst);
    *get_mode.lock().unwrap() = GetMode::TruncateThenResume {
        payload: large_payload,
        cut_at: 256 * 1024,
        resume_error_status: Some(429),
    };
    let buffered_err = repl.get_blob(&large_id).await.unwrap_err();
    assert!(
        matches!(buffered_err, StoreError::ResourceExhausted(_)),
        "expected ResourceExhausted when buffered get_blob resume GET returns HTTP 429, got {buffered_err:?}"
    );
    assert_eq!(
        get_calls.load(Ordering::SeqCst),
        2,
        "buffered get_blob resume GET hitting HTTP 429 must not retry"
    );
    assert_eq!(resume_requests_seen.load(Ordering::SeqCst), 1);

    get_calls.store(0, Ordering::SeqCst);
    resume_requests_seen.store(0, Ordering::SeqCst);
    let mut err_rx = repl
        .get_blob_range_stream(large_rec, 0, None)
        .await
        .unwrap()
        .expect("initial chunk arrives before mid-stream disconnect");
    let mut stream_err = None;
    while let Some(item) = err_rx.recv().await {
        if let Err(err) = item {
            stream_err = Some(err);
            break;
        }
    }
    assert!(
        matches!(stream_err, Some(StoreError::ResourceExhausted(_))),
        "expected ResourceExhausted when resume GET returns HTTP 429, got {stream_err:?}"
    );
    assert_eq!(
        get_calls.load(Ordering::SeqCst),
        2,
        "resume GET hitting HTTP 429 must not retry"
    );
    assert_eq!(resume_requests_seen.load(Ordering::SeqCst), 1);

    server.abort();
}

#[tokio::test]
async fn replicated_single_replica_retries_primary_503_once_without_touching_peer() {
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::io::AsyncWriteExt;

    use crate::store::replicatedblob::SMALL_BLOB_MAX_BYTES;
    use crate::store::{
        BlobRecord, BlobStore, MemoryBlobStore, MemoryMetadataStore, MetadataStore,
        ReplicatedBlobStore, ReplicatedBlobStoreConfig,
    };

    struct CountingPeerBlobStore {
        inner: MemoryBlobStore,
        read_calls: AtomicUsize,
    }

    impl CountingPeerBlobStore {
        fn new(location: &str) -> Self {
            Self {
                inner: MemoryBlobStore::with_location(location),
                read_calls: AtomicUsize::new(0),
            }
        }
    }

    #[async_trait::async_trait]
    impl BlobStore for CountingPeerBlobStore {
        fn location_id(&self) -> &str {
            self.inner.location_id()
        }

        async fn put_blob(&self, blob_id: &[u8], data: Bytes) -> StoreResult<()> {
            self.inner.put_blob(blob_id, data).await
        }

        async fn get_blob(&self, blob_id: &[u8]) -> StoreResult<Option<Bytes>> {
            self.read_calls.fetch_add(1, Ordering::SeqCst);
            self.inner.get_blob(blob_id).await
        }

        async fn get_blob_range(
            &self,
            blob_id: &[u8],
            offset: u64,
            length: Option<u64>,
        ) -> StoreResult<Option<Bytes>> {
            self.read_calls.fetch_add(1, Ordering::SeqCst);
            self.inner.get_blob_range(blob_id, offset, length).await
        }

        async fn get_blob_range_with_record(
            &self,
            record: &BlobRecord,
            offset: u64,
            length: Option<u64>,
        ) -> StoreResult<Option<Bytes>> {
            self.read_calls.fetch_add(1, Ordering::SeqCst);
            self.inner
                .get_blob_range_with_record(record, offset, length)
                .await
        }

        async fn has_blob(&self, blob_id: &[u8]) -> StoreResult<bool> {
            self.read_calls.fetch_add(1, Ordering::SeqCst);
            self.inner.has_blob(blob_id).await
        }
    }

    #[derive(Clone)]
    enum PrimaryGetMode {
        FailFirst503ThenOk(Bytes),
        AlwaysStatus { code: u16, body: &'static str },
    }

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let get_calls = Arc::new(AtomicUsize::new(0));
    let get_mode = Arc::new(Mutex::new(PrimaryGetMode::AlwaysStatus {
        code: 503,
        body: "unavailable",
    }));

    let get_calls_bg = Arc::clone(&get_calls);
    let get_mode_bg = Arc::clone(&get_mode);
    let server = tokio::spawn(async move {
        let http_error_resp = |code: u16, msg: &str| -> Vec<u8> {
            let reason = match code {
                401 => "Unauthorized",
                403 => "Forbidden",
                404 => "Not Found",
                429 => "Too Many Requests",
                503 => "Service Unavailable",
                _ => "Error",
            };
            let body = format!("{{\"error\":{{\"code\":{code},\"message\":\"{msg}\"}}}}");
            format!(
                "HTTP/1.1 {code} {reason}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            )
            .into_bytes()
        };

        loop {
            let Ok((mut stream, _)) = listener.accept().await else {
                break;
            };
            let get_calls = Arc::clone(&get_calls_bg);
            let get_mode = Arc::clone(&get_mode_bg);
            tokio::spawn(async move {
                let Some((req_line, headers)) =
                    read_http_request_head_and_drain_body(&mut stream).await
                else {
                    return;
                };
                if req_line.starts_with("POST /storage/v1/b") {
                    let _ = stream
                        .write_all(
                            b"HTTP/1.0 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}",
                        )
                        .await;
                    let _ = stream.shutdown().await;
                    return;
                }

                let attempt = get_calls.fetch_add(1, Ordering::SeqCst);
                let mode = get_mode.lock().unwrap().clone();
                match mode {
                    PrimaryGetMode::AlwaysStatus { code, body } => {
                        let _ = stream.write_all(&http_error_resp(code, body)).await;
                        let _ = stream.shutdown().await;
                    }
                    PrimaryGetMode::FailFirst503ThenOk(payload) => {
                        if attempt == 0 {
                            let _ = stream
                                .write_all(&http_error_resp(503, "transient 503"))
                                .await;
                            let _ = stream.shutdown().await;
                            return;
                        }
                        let range_hdr = headers
                            .iter()
                            .find(|(k, _)| k == "range")
                            .map(|(_, v)| v.as_str());
                        if let Some(range) = range_hdr {
                            let spec = range.strip_prefix("bytes=").unwrap_or("0-0");
                            let (start_s, end_s) = spec.split_once('-').unwrap_or(("0", ""));
                            let start: usize = start_s.parse().unwrap_or(0);
                            let end: usize = if end_s.is_empty() {
                                payload.len().saturating_sub(1)
                            } else {
                                end_s
                                    .parse::<usize>()
                                    .unwrap_or(payload.len().saturating_sub(1))
                                    .min(payload.len().saturating_sub(1))
                            };
                            let slice = &payload[start..=end];
                            let head = format!(
                                "HTTP/1.1 206 Partial Content\r\nContent-Range: bytes {start}-{end}/{}\r\nContent-Length: {}\r\nx-goog-generation: 1\r\nx-goog-stored-content-length: {}\r\nConnection: close\r\n\r\n",
                                payload.len(),
                                slice.len(),
                                payload.len()
                            );
                            let _ = stream.write_all(head.as_bytes()).await;
                            let _ = stream.write_all(slice).await;
                        } else {
                            let head = format!(
                                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nx-goog-generation: 1\r\nx-goog-stored-content-length: {}\r\nConnection: close\r\n\r\n",
                                payload.len(),
                                payload.len()
                            );
                            let _ = stream.write_all(head.as_bytes()).await;
                            let _ = stream.write_all(&payload).await;
                        }
                        let _ = stream.shutdown().await;
                    }
                }
            });
        }
    });

    let primary_gcs = Arc::new(
        GcsBlobStore::connect(&GcsConnectConfig {
            bucket: "single-replica-primary".to_string(),
            endpoint: Some(format!("http://{addr}")),
            emulator: true,
            disable_read_retries: true,
        })
        .await
        .unwrap(),
    );
    let peer = Arc::new(CountingPeerBlobStore::new("gs://configured-peer"));
    let metadata: Arc<dyn MetadataStore> = Arc::new(MemoryMetadataStore::new());
    metadata.register_project("proj", None).await.unwrap();

    let repl = Arc::new(ReplicatedBlobStore::new(
        primary_gcs,
        vec![peer.clone()],
        metadata.clone(),
        ReplicatedBlobStoreConfig::default(),
    ));

    // 1. Single-replica small blob (`replicated_locations = [primary]`):
    //    one transient 503 retries primary once (2 GETs to primary, 0 to peer) and succeeds
    //    across get_blob, get_blob_range_with_record (full and EOF), and has_blob.
    let small_id = vec![0x71u8; 20];
    let small_payload = Bytes::from_static(b"primary-only small payload surviving one 503");
    let small_rec = BlobRecord {
        blob_id: small_id.clone(),
        content_size: small_payload.len() as u64,
        inline_content: None,
        primary_location: Some("gs://single-replica-primary".to_string()),
        replicated_locations: vec!["gs://single-replica-primary".to_string()],
    };
    metadata.put_blob_record("proj", &small_rec).await.unwrap();

    *get_mode.lock().unwrap() = PrimaryGetMode::FailFirst503ThenOk(small_payload.clone());

    get_calls.store(0, Ordering::SeqCst);
    peer.read_calls.store(0, Ordering::SeqCst);
    assert_eq!(
        repl.get_blob(&small_id).await.unwrap(),
        Some(small_payload.clone())
    );
    assert_eq!(get_calls.load(Ordering::SeqCst), 2);
    assert_eq!(peer.read_calls.load(Ordering::SeqCst), 0);

    get_calls.store(0, Ordering::SeqCst);
    peer.read_calls.store(0, Ordering::SeqCst);
    assert_eq!(
        repl.get_blob_range_with_record(&small_rec, 0, None)
            .await
            .unwrap(),
        Some(small_payload.clone())
    );
    assert_eq!(get_calls.load(Ordering::SeqCst), 2);
    assert_eq!(peer.read_calls.load(Ordering::SeqCst), 0);

    get_calls.store(0, Ordering::SeqCst);
    peer.read_calls.store(0, Ordering::SeqCst);
    assert_eq!(
        repl.get_blob_range_with_record(&small_rec, small_payload.len() as u64, None)
            .await
            .unwrap(),
        Some(Bytes::new())
    );
    assert_eq!(get_calls.load(Ordering::SeqCst), 2);
    assert_eq!(peer.read_calls.load(Ordering::SeqCst), 0);

    get_calls.store(0, Ordering::SeqCst);
    peer.read_calls.store(0, Ordering::SeqCst);
    assert!(repl.has_blob(&small_id).await.unwrap());
    assert_eq!(get_calls.load(Ordering::SeqCst), 2);
    assert_eq!(peer.read_calls.load(Ordering::SeqCst), 0);

    // 2. Single-replica large blob (> SMALL_BLOB_MAX_BYTES): initial stream open and ranged read
    //    both survive a single primary 503 with 2 GETs to primary and 0 to peer.
    let large_id = vec![0x72u8; 20];
    let large_len = SMALL_BLOB_MAX_BYTES as usize + 64 * 1024;
    let large_payload: Bytes = (0..large_len)
        .map(|i| ((i * 17 + 3) & 0xff) as u8)
        .collect();
    let large_rec = BlobRecord {
        blob_id: large_id.clone(),
        content_size: large_len as u64,
        inline_content: None,
        primary_location: Some("gs://single-replica-primary".to_string()),
        replicated_locations: vec!["gs://single-replica-primary".to_string()],
    };
    metadata.put_blob_record("proj", &large_rec).await.unwrap();

    *get_mode.lock().unwrap() = PrimaryGetMode::FailFirst503ThenOk(large_payload.clone());

    get_calls.store(0, Ordering::SeqCst);
    peer.read_calls.store(0, Ordering::SeqCst);
    let mut rx = repl
        .clone()
        .get_blob_range_stream(large_rec.clone(), 0, None)
        .await
        .unwrap()
        .expect("single-replica large stream should recover after 1 retry");
    let mut streamed = Vec::new();
    while let Some(item) = rx.recv().await {
        streamed.extend_from_slice(&item.unwrap());
    }
    assert_eq!(streamed.as_slice(), large_payload.as_ref());
    assert_eq!(get_calls.load(Ordering::SeqCst), 2);
    assert_eq!(peer.read_calls.load(Ordering::SeqCst), 0);

    get_calls.store(0, Ordering::SeqCst);
    peer.read_calls.store(0, Ordering::SeqCst);
    assert_eq!(
        repl.get_blob_range_with_record(&large_rec, 1024, Some(4096))
            .await
            .unwrap(),
        Some(large_payload.slice(1024..5120))
    );
    assert_eq!(get_calls.load(Ordering::SeqCst), 2);
    assert_eq!(peer.read_calls.load(Ordering::SeqCst), 0);

    // 3. Negative controls for single-replica blob:
    //    - Persistent 503 fails after exactly 2 GETs (1 initial + 1 retry).
    //    - 429 fails immediately in 1 GET with ResourceExhausted.
    //    - 401/403 fail immediately in 1 GET with sanitized Backend (Code::Internal).
    //    - 404 returns Ok(None) immediately in 1 GET.
    *get_mode.lock().unwrap() = PrimaryGetMode::AlwaysStatus {
        code: 503,
        body: "persistent 503",
    };
    get_calls.store(0, Ordering::SeqCst);
    peer.read_calls.store(0, Ordering::SeqCst);
    assert!(matches!(
        repl.get_blob(&small_id).await,
        Err(StoreError::Unavailable(_))
    ));
    assert_eq!(get_calls.load(Ordering::SeqCst), 2);
    assert_eq!(peer.read_calls.load(Ordering::SeqCst), 0);

    *get_mode.lock().unwrap() = PrimaryGetMode::AlwaysStatus {
        code: 429,
        body: "quota exceeded",
    };
    get_calls.store(0, Ordering::SeqCst);
    assert!(matches!(
        repl.get_blob(&small_id).await,
        Err(StoreError::ResourceExhausted(_))
    ));
    assert_eq!(get_calls.load(Ordering::SeqCst), 1);

    for auth_code in [401u16, 403u16] {
        *get_mode.lock().unwrap() = PrimaryGetMode::AlwaysStatus {
            code: auth_code,
            body: "service-account-secret-leak",
        };
        get_calls.store(0, Ordering::SeqCst);
        let err = repl.get_blob(&small_id).await.unwrap_err();
        let StoreError::Backend(msg) = &err else {
            panic!("HTTP {auth_code} must map to StoreError::Backend, got {err:?}");
        };
        assert_eq!(msg, BACKEND_AUTH_ERROR_MSG);
        assert!(!msg.contains("service-account-secret-leak"));
        assert_eq!(tonic::Status::from(err).code(), tonic::Code::Internal);
        assert_eq!(get_calls.load(Ordering::SeqCst), 1);
    }

    *get_mode.lock().unwrap() = PrimaryGetMode::AlwaysStatus {
        code: 404,
        body: "not found",
    };
    get_calls.store(0, Ordering::SeqCst);
    assert_eq!(repl.get_blob(&small_id).await.unwrap(), None);
    assert_eq!(get_calls.load(Ordering::SeqCst), 1);

    // 4. Contrast: when the peer IS listed in `replicated_locations`, primary 503 fails in
    //    1 GET and immediately fails over to the peer.
    let repl_small_id = vec![0x73u8; 20];
    peer.put_blob(&repl_small_id, small_payload.clone())
        .await
        .unwrap();
    let repl_small_rec = BlobRecord {
        blob_id: repl_small_id.clone(),
        content_size: small_payload.len() as u64,
        inline_content: None,
        primary_location: Some("gs://single-replica-primary".to_string()),
        replicated_locations: vec![
            "gs://single-replica-primary".to_string(),
            "gs://configured-peer".to_string(),
        ],
    };
    metadata
        .put_blob_record("proj", &repl_small_rec)
        .await
        .unwrap();

    let repl_large_id = vec![0x74u8; 20];
    peer.put_blob(&repl_large_id, large_payload.clone())
        .await
        .unwrap();
    let repl_large_rec = BlobRecord {
        blob_id: repl_large_id.clone(),
        content_size: large_len as u64,
        inline_content: None,
        primary_location: Some("gs://single-replica-primary".to_string()),
        replicated_locations: vec![
            "gs://single-replica-primary".to_string(),
            "gs://configured-peer".to_string(),
        ],
    };
    metadata
        .put_blob_record("proj", &repl_large_rec)
        .await
        .unwrap();

    *get_mode.lock().unwrap() = PrimaryGetMode::AlwaysStatus {
        code: 503,
        body: "primary down",
    };

    get_calls.store(0, Ordering::SeqCst);
    peer.read_calls.store(0, Ordering::SeqCst);
    assert_eq!(
        repl.get_blob(&repl_small_id).await.unwrap(),
        Some(small_payload)
    );
    assert_eq!(get_calls.load(Ordering::SeqCst), 1);
    assert_eq!(peer.read_calls.load(Ordering::SeqCst), 1);

    get_calls.store(0, Ordering::SeqCst);
    peer.read_calls.store(0, Ordering::SeqCst);
    let mut rx = repl
        .clone()
        .get_blob_range_stream(repl_large_rec, 0, None)
        .await
        .unwrap()
        .expect("replicated large stream should fail over to peer");
    let mut peer_streamed = Vec::new();
    while let Some(item) = rx.recv().await {
        peer_streamed.extend_from_slice(&item.unwrap());
    }
    assert_eq!(peer_streamed.as_slice(), large_payload.as_ref());
    assert_eq!(get_calls.load(Ordering::SeqCst), 1);
    assert_eq!(peer.read_calls.load(Ordering::SeqCst), 1);

    get_calls.store(0, Ordering::SeqCst);
    peer.read_calls.store(0, Ordering::SeqCst);
    assert!(repl.has_blob(&repl_small_id).await.unwrap());
    assert_eq!(get_calls.load(Ordering::SeqCst), 1);
    assert_eq!(peer.read_calls.load(Ordering::SeqCst), 1);

    server.abort();
}

#[tokio::test]
async fn gcs_blob_store_contract_suite_emulator() {
    let require_gcs = matches!(
        std::env::var("JJ_SERVER_REQUIRE_GCS").ok().as_deref(),
        Some("1" | "true" | "TRUE" | "yes" | "YES")
    );
    let emulator_host = std::env::var("STORAGE_EMULATOR_HOST")
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());
    let Some(endpoint) = emulator_host else {
        if require_gcs {
            panic!(
                "gcs_blob_store_contract_suite_emulator: JJ_SERVER_REQUIRE_GCS=1 but \
                 STORAGE_EMULATOR_HOST is not set"
            );
        }
        return;
    };
    let bucket_suffix = uuid::Uuid::new_v4().simple().to_string();
    let bucket = format!("jj-server-contract-{}", &bucket_suffix[..12]);
    let cfg = GcsConnectConfig {
        bucket,
        endpoint: Some(endpoint),
        emulator: true,
        disable_read_retries: false,
    };
    let store = Arc::new(GcsBlobStore::connect(&cfg).await.unwrap());
    crate::store::tests::run_blob_store_contract_tests(store).await;
}
