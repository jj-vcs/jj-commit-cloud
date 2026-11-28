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

use std::convert::Infallible;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use super::*;

async fn call_service<S, Req>(svc: &mut S, req: Req) -> Result<S::Response, S::Error>
where
    S: Service<Req>,
{
    std::future::poll_fn(|cx| svc.poll_ready(cx)).await?;
    svc.call(req).await
}

async fn next_frame<B: Body + Unpin>(body: &mut B) -> Option<Result<Frame<B::Data>, B::Error>> {
    std::future::poll_fn(|cx| Pin::new(&mut *body).poll_frame(cx)).await
}

#[test]
fn parse_grpc_timeout_handles_all_units_and_rejects_malformed() {
    assert_eq!(parse_grpc_timeout("1H"), Some(Duration::from_secs(3600)));
    assert_eq!(parse_grpc_timeout("2M"), Some(Duration::from_secs(120)));
    assert_eq!(parse_grpc_timeout("10S"), Some(Duration::from_secs(10)));
    assert_eq!(parse_grpc_timeout("500m"), Some(Duration::from_millis(500)));
    assert_eq!(
        parse_grpc_timeout("1000u"),
        Some(Duration::from_micros(1000))
    );
    assert_eq!(
        parse_grpc_timeout("500000n"),
        Some(Duration::from_nanos(500_000))
    );
    assert_eq!(parse_grpc_timeout("0n"), Some(Duration::ZERO));
    assert_eq!(parse_grpc_timeout("0m"), Some(Duration::ZERO));
    assert_eq!(parse_grpc_timeout("00000000S"), Some(Duration::ZERO));
    assert_eq!(
        parse_grpc_timeout("99999999H"),
        Some(Duration::from_secs(99_999_999 * 3600))
    );

    for invalid in [
        "",
        "S",
        "10",
        "10s",
        "10ms",
        "-5S",
        "+5S",
        " 5S",
        "5S ",
        "100000000S",
        "12aS",
    ] {
        assert_eq!(parse_grpc_timeout(invalid), None, "input={invalid:?}");
    }
}

#[test]
fn sanitize_grpc_error_message_strips_controls_and_bounds_utf8_safely() {
    assert_eq!(
        sanitize_grpc_error_message("hello\r\nworld\0\x1f\x7f!"),
        "hello  world   !"
    );

    let raw_invalid = [b'o', b'k', b'\n', 0xff, 0xfe, b'!'];
    let sanitized_bytes = sanitize_grpc_error_bytes(&raw_invalid);
    assert!(sanitized_bytes.starts_with("ok "));
    assert!(sanitized_bytes.contains('\u{fffd}'));
    assert!(!sanitized_bytes.bytes().any(|b| b.is_ascii_control()));

    // Oversized multi-byte UTF-8 (4-byte emoji and 3-byte CJK) truncates on a
    // char boundary without panicking and stays within MAX_GRPC_ERROR_MESSAGE_BYTES.
    let emojis = "🚀".repeat(800);
    let truncated_emojis = sanitize_grpc_error_message(&emojis);
    assert!(truncated_emojis.len() <= MAX_GRPC_ERROR_MESSAGE_BYTES);
    assert!(truncated_emojis.ends_with("..."));

    let cjk = "漢".repeat(1000);
    let truncated_cjk = sanitize_grpc_error_message(&cjk);
    assert!(truncated_cjk.len() <= MAX_GRPC_ERROR_MESSAGE_BYTES);
    assert!(truncated_cjk.ends_with("..."));
}

#[test]
fn sanitize_response_grpc_message_preserves_valid_percent_encoding_and_bounds_headers() {
    // Tonic 0.12 encodes `' '` as `%20` and leaves `'%'` raw; sanitization must preserve
    // exact decoded content without double-encoding and be idempotent across repeated calls.
    let mut normal_resp = tonic::Status::invalid_argument("café 100% done").into_http();
    sanitize_response_grpc_message(normal_resp.headers_mut());
    let after_first = normal_resp
        .headers()
        .get(GRPC_MESSAGE_HEADER)
        .unwrap()
        .to_str()
        .unwrap()
        .to_string();
    assert!(!after_first.contains(' '));
    let parsed = tonic::Status::from_header_map(normal_resp.headers()).unwrap();
    assert_eq!(parsed.message(), "café 100% done");

    sanitize_response_grpc_message(normal_resp.headers_mut());
    let after_second = normal_resp
        .headers()
        .get(GRPC_MESSAGE_HEADER)
        .unwrap()
        .to_str()
        .unwrap()
        .to_string();
    assert_eq!(after_first, after_second);

    // Leading/trailing and interior control chars encode as `%20` (not raw HTTP OWS spaces).
    let mut ctrl_resp = tonic::Status::internal("\r\nline1\r\nline2\0\n").into_http();
    sanitize_response_grpc_message(ctrl_resp.headers_mut());
    let ctrl_raw = ctrl_resp
        .headers()
        .get(GRPC_MESSAGE_HEADER)
        .unwrap()
        .to_str()
        .unwrap();
    assert!(ctrl_raw.starts_with("%20%20"));
    assert!(ctrl_raw.ends_with("%20%20"));
    assert!(!ctrl_raw.contains(' '));
    let parsed_ctrl = tonic::Status::from_header_map(ctrl_resp.headers()).unwrap();
    assert_eq!(parsed_ctrl.message(), "  line1  line2  ");

    // Oversized multi-byte percent-encoded header truncates on a char boundary.
    let huge_msg = "🎉".repeat(600);
    let mut huge_resp = tonic::Status::internal(huge_msg).into_http();
    sanitize_response_grpc_message(huge_resp.headers_mut());
    let raw_hdr = huge_resp
        .headers()
        .get(GRPC_MESSAGE_HEADER)
        .unwrap()
        .as_bytes();
    assert!(raw_hdr.len() <= MAX_GRPC_ERROR_MESSAGE_BYTES);
    let parsed_huge = tonic::Status::from_header_map(huge_resp.headers()).unwrap();
    assert!(parsed_huge.message().ends_with("..."));
    assert!(parsed_huge.message().starts_with("🎉"));
}

#[test]
fn extract_panic_summary_handles_string_and_non_string_payloads() {
    let s: Box<dyn Any + Send> = Box::new("boom\nsecret");
    assert_eq!(extract_panic_summary(&*s), "boom secret");

    let owned: Box<dyn Any + Send> = Box::new("x".repeat(500));
    let summary = extract_panic_summary(&*owned);
    assert_eq!(summary.len(), MAX_PANIC_SUMMARY_BYTES);
    assert!(summary.ends_with("..."));

    let num: Box<dyn Any + Send> = Box::new(42usize);
    assert_eq!(extract_panic_summary(&*num), "non-string panic payload");
}

struct StreamTestBody {
    step: u8,
    mode: StreamBodyMode,
    saw_deadline_in_poll: Arc<AtomicBool>,
}

#[derive(Clone, Copy)]
enum StreamBodyMode {
    PanicAfterChunk,
    OversizedTrailer,
    StallAfterChunk,
    TrailerThenPanic,
    ErrStatusOversized,
    PanicInTraitMethods,
    PanicOnDrop,
}

impl Body for StreamTestBody {
    type Data = Bytes;
    type Error = tonic::Status;

    fn poll_frame(
        self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        let this = self.get_mut();
        if remaining_rpc_deadline().is_some_and(|rem| !rem.is_zero()) {
            this.saw_deadline_in_poll.store(true, Ordering::SeqCst);
        }
        match (this.mode, this.step) {
            (StreamBodyMode::PanicAfterChunk, 0) => {
                this.step = 1;
                Poll::Ready(Some(Ok(Frame::data(Bytes::from_static(b"chunk-1")))))
            }
            (StreamBodyMode::PanicAfterChunk, _) => {
                panic!("streaming body exploded\nwith detail");
            }
            (StreamBodyMode::OversizedTrailer, 0) => {
                this.step = 1;
                let msg = format!("\nboom\r\n{}", "Z".repeat(4000));
                let status_resp = tonic::Status::internal(msg).into_http();
                let mut trailers = HeaderMap::new();
                trailers.insert("grpc-status", HeaderValue::from_static("13"));
                trailers.insert(
                    GRPC_MESSAGE_HEADER,
                    status_resp
                        .headers()
                        .get(GRPC_MESSAGE_HEADER)
                        .unwrap()
                        .clone(),
                );
                Poll::Ready(Some(Ok(Frame::trailers(trailers))))
            }
            (StreamBodyMode::OversizedTrailer, _) => Poll::Ready(None),
            (StreamBodyMode::StallAfterChunk, 0) => {
                this.step = 1;
                Poll::Ready(Some(Ok(Frame::data(Bytes::from_static(b"first-chunk")))))
            }
            (StreamBodyMode::StallAfterChunk, _) => Poll::Pending,
            (StreamBodyMode::TrailerThenPanic, 0) => {
                this.step = 1;
                let mut trailers = HeaderMap::new();
                trailers.insert("grpc-status", HeaderValue::from_static("0"));
                Poll::Ready(Some(Ok(Frame::trailers(trailers))))
            }
            (StreamBodyMode::TrailerThenPanic, _) => {
                panic!("inner body must never be polled after yielding trailers");
            }
            (StreamBodyMode::ErrStatusOversized, 0) => {
                this.step = 1;
                let msg = "🚀 ".repeat(500);
                Poll::Ready(Some(Err(tonic::Status::invalid_argument(msg))))
            }
            (StreamBodyMode::ErrStatusOversized, _) => Poll::Ready(None),
            (StreamBodyMode::PanicInTraitMethods | StreamBodyMode::PanicOnDrop, _) => {
                Poll::Ready(None)
            }
        }
    }

    fn is_end_stream(&self) -> bool {
        if matches!(self.mode, StreamBodyMode::PanicInTraitMethods) {
            panic!("is_end_stream exploded");
        }
        false
    }

    fn size_hint(&self) -> http_body::SizeHint {
        if matches!(self.mode, StreamBodyMode::PanicInTraitMethods) {
            panic!("size_hint exploded");
        }
        http_body::SizeHint::default()
    }
}

impl Drop for StreamTestBody {
    fn drop(&mut self) {
        if matches!(self.mode, StreamBodyMode::PanicOnDrop) {
            panic!("streaming body drop exploded");
        }
    }
}

#[derive(Clone)]
struct TestService {
    mode: TestMode,
    saw_deadline_in_call: Arc<AtomicBool>,
    saw_deadline_in_fut: Arc<AtomicBool>,
    saw_deadline_in_body: Arc<AtomicBool>,
}

#[derive(Clone, Copy)]
enum TestMode {
    Ok,
    SyncPanic,
    AsyncPanic,
    NonStringAsyncPanic,
    PollReadyPanic,
    OversizedError,
    StreamingPanicBody,
    StreamingOversizedTrailer,
    StreamingStallBody,
    StreamingTrailerThenPanic,
    StreamingErrStatusOversized,
    StreamingTraitMethodPanic,
    StreamingDropPanic,
    SlowPendingFuture,
    DelayedOk(Duration),
    LoadShedUnavailable,
    TracingEmitStreaming,
}

impl Service<http::Request<()>> for TestService {
    type Response = http::Response<tonic::body::BoxBody>;
    type Error = Infallible;
    type Future = BoxFuture<'static, Result<Self::Response, Self::Error>>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        if matches!(self.mode, TestMode::PollReadyPanic) {
            panic!("poll_ready exploded");
        }
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, _req: http::Request<()>) -> Self::Future {
        if current_rpc_deadline().is_some() {
            self.saw_deadline_in_call.store(true, Ordering::SeqCst);
        }
        let mode = self.mode;
        let saw_fut = Arc::clone(&self.saw_deadline_in_fut);
        let saw_body = Arc::clone(&self.saw_deadline_in_body);
        match mode {
            TestMode::SyncPanic => panic!("sync boom\nwith newline"),
            TestMode::AsyncPanic => Box::pin(async move {
                tokio::task::yield_now().await;
                panic!("async boom");
            }),
            TestMode::NonStringAsyncPanic => Box::pin(async move {
                std::panic::panic_any(12345u64);
            }),
            TestMode::OversizedError => Box::pin(async move {
                let msg = format!("bad\n{}", "A".repeat(4000));
                Ok(tonic::Status::internal(msg).into_http())
            }),
            TestMode::StreamingPanicBody => Box::pin(async move {
                let body = tonic::body::BoxBody::new(StreamTestBody {
                    step: 0,
                    mode: StreamBodyMode::PanicAfterChunk,
                    saw_deadline_in_poll: saw_body,
                });
                Ok(http::Response::builder()
                    .status(200)
                    .header("content-type", "application/grpc")
                    .body(body)
                    .unwrap())
            }),
            TestMode::StreamingOversizedTrailer => Box::pin(async move {
                let body = tonic::body::BoxBody::new(StreamTestBody {
                    step: 0,
                    mode: StreamBodyMode::OversizedTrailer,
                    saw_deadline_in_poll: saw_body,
                });
                Ok(http::Response::builder()
                    .status(200)
                    .header("content-type", "application/grpc")
                    .body(body)
                    .unwrap())
            }),
            TestMode::StreamingStallBody => Box::pin(async move {
                let body = tonic::body::BoxBody::new(StreamTestBody {
                    step: 0,
                    mode: StreamBodyMode::StallAfterChunk,
                    saw_deadline_in_poll: saw_body,
                });
                Ok(http::Response::builder()
                    .status(200)
                    .header("content-type", "application/grpc")
                    .body(body)
                    .unwrap())
            }),
            TestMode::StreamingTrailerThenPanic => Box::pin(async move {
                let body = tonic::body::BoxBody::new(StreamTestBody {
                    step: 0,
                    mode: StreamBodyMode::TrailerThenPanic,
                    saw_deadline_in_poll: saw_body,
                });
                Ok(http::Response::builder()
                    .status(200)
                    .header("content-type", "application/grpc")
                    .body(body)
                    .unwrap())
            }),
            TestMode::StreamingErrStatusOversized => Box::pin(async move {
                let body = tonic::body::BoxBody::new(StreamTestBody {
                    step: 0,
                    mode: StreamBodyMode::ErrStatusOversized,
                    saw_deadline_in_poll: saw_body,
                });
                Ok(http::Response::builder()
                    .status(200)
                    .header("content-type", "application/grpc")
                    .body(body)
                    .unwrap())
            }),
            TestMode::StreamingTraitMethodPanic => Box::pin(async move {
                let body = tonic::body::BoxBody::new(StreamTestBody {
                    step: 0,
                    mode: StreamBodyMode::PanicInTraitMethods,
                    saw_deadline_in_poll: saw_body,
                });
                Ok(http::Response::builder()
                    .status(200)
                    .header("content-type", "application/grpc")
                    .body(body)
                    .unwrap())
            }),
            TestMode::StreamingDropPanic => Box::pin(async move {
                let body = tonic::body::BoxBody::new(StreamTestBody {
                    step: 0,
                    mode: StreamBodyMode::PanicOnDrop,
                    saw_deadline_in_poll: saw_body,
                });
                Ok(http::Response::builder()
                    .status(200)
                    .header("content-type", "application/grpc")
                    .body(body)
                    .unwrap())
            }),
            TestMode::SlowPendingFuture => Box::pin(async move {
                tokio::time::sleep(Duration::from_secs(5)).await;
                Ok(http::Response::builder()
                    .status(200)
                    .header("content-type", "application/grpc")
                    .header("grpc-status", "0")
                    .body(tonic::body::empty_body())
                    .unwrap())
            }),
            TestMode::DelayedOk(delay) => Box::pin(async move {
                tokio::time::sleep(delay).await;
                Ok(http::Response::builder()
                    .status(200)
                    .header("content-type", "application/grpc")
                    .header("grpc-status", "0")
                    .body(tonic::body::empty_body())
                    .unwrap())
            }),
            TestMode::LoadShedUnavailable => Box::pin(async move {
                Ok(tonic::Status::resource_exhausted("server overloaded").into_http())
            }),
            TestMode::TracingEmitStreaming => Box::pin(async move {
                tracing::info!("handler_log_inside_fut");
                struct LoggingBody {
                    step: u8,
                }
                impl Body for LoggingBody {
                    type Data = Bytes;
                    type Error = tonic::Status;

                    fn poll_frame(
                        self: Pin<&mut Self>,
                        _cx: &mut Context<'_>,
                    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
                        let this = self.get_mut();
                        match this.step {
                            0 => {
                                this.step = 1;
                                tracing::info!("body_log_inside_poll");
                                Poll::Ready(Some(Ok(Frame::data(Bytes::from_static(b"ok")))))
                            }
                            _ => Poll::Ready(None),
                        }
                    }
                }
                let body = tonic::body::BoxBody::new(LoggingBody { step: 0 });
                Ok(http::Response::builder()
                    .status(200)
                    .header("content-type", "application/grpc")
                    .body(body)
                    .unwrap())
            }),
            TestMode::Ok | TestMode::PollReadyPanic => Box::pin(async move {
                if remaining_rpc_deadline().is_some_and(|rem| !rem.is_zero()) {
                    saw_fut.store(true, Ordering::SeqCst);
                }
                Ok(http::Response::builder()
                    .status(200)
                    .header("content-type", "application/grpc")
                    .header("grpc-status", "0")
                    .body(tonic::body::empty_body())
                    .unwrap())
            }),
        }
    }
}

fn make_test_service(
    mode: TestMode,
) -> (
    TestService,
    Arc<AtomicBool>,
    Arc<AtomicBool>,
    Arc<AtomicBool>,
) {
    let in_call = Arc::new(AtomicBool::new(false));
    let in_fut = Arc::new(AtomicBool::new(false));
    let in_body = Arc::new(AtomicBool::new(false));
    (
        TestService {
            mode,
            saw_deadline_in_call: Arc::clone(&in_call),
            saw_deadline_in_fut: Arc::clone(&in_fut),
            saw_deadline_in_body: Arc::clone(&in_body),
        },
        in_call,
        in_fut,
        in_body,
    )
}

#[tokio::test]
async fn resilience_layer_catches_sync_async_and_poll_ready_panics_and_increments_metric() {
    let metrics = ServerMetrics::new();

    for (idx, mode) in [
        TestMode::SyncPanic,
        TestMode::AsyncPanic,
        TestMode::NonStringAsyncPanic,
        TestMode::PollReadyPanic,
    ]
    .into_iter()
    .enumerate()
    {
        let (inner, _, _, _) = make_test_service(mode);
        let mut svc = ResilienceLayer::new(metrics.clone()).layer(inner);
        let req = http::Request::builder()
            .uri("/commit_cloud.backend.BackendService/ReadCommit")
            .body(())
            .unwrap();
        let resp = call_service(&mut svc, req).await.unwrap();
        assert_eq!(resp.status(), http::StatusCode::OK);
        assert_eq!(
            resp.headers()
                .get("content-type")
                .and_then(|v| v.to_str().ok()),
            Some("application/grpc")
        );
        assert_eq!(
            resp.headers()
                .get("grpc-status")
                .and_then(|v| v.to_str().ok()),
            Some("13")
        );
        let status = tonic::Status::from_header_map(resp.headers()).unwrap();
        assert_eq!(status.code(), tonic::Code::Internal);
        assert_eq!(status.message(), "internal server error");
        assert_eq!(metrics.snapshot().panics_total, (idx + 1) as u64);
    }

    assert!(
        metrics
            .render_prometheus()
            .contains("cloudjj_panics_total 4\n")
    );
}

#[tokio::test]
async fn resilience_body_catches_streaming_panics_scopes_deadline_and_sanitizes_trailers() {
    let metrics = ServerMetrics::new();

    // Streaming panic after an initial data chunk yields a terminal INTERNAL trailer,
    // terminates the stream, propagates RPC_DEADLINE during poll_frame, and counts panics.
    let (inner_panic, _, _, in_body_panic) = make_test_service(TestMode::StreamingPanicBody);
    let mut svc_panic = ResilienceLayer::new(metrics.clone()).layer(inner_panic);
    let req = http::Request::builder()
        .uri("/commit_cloud.backend.BackendService/ReadFile")
        .header(GRPC_TIMEOUT_HEADER, "5S")
        .body(())
        .unwrap();
    let mut body = call_service(&mut svc_panic, req).await.unwrap().into_body();

    let first = next_frame(&mut body).await.unwrap().unwrap();
    assert_eq!(first.into_data().unwrap(), Bytes::from_static(b"chunk-1"));
    assert!(in_body_panic.load(Ordering::SeqCst));

    let second = next_frame(&mut body).await.unwrap().unwrap();
    let trailers = second.into_trailers().expect("expected terminal trailers");
    assert_eq!(
        trailers.get("grpc-status").and_then(|v| v.to_str().ok()),
        Some("13")
    );
    let status = tonic::Status::from_header_map(&trailers).unwrap();
    assert_eq!(status.code(), tonic::Code::Internal);
    assert_eq!(status.message(), "internal server error");
    assert!(next_frame(&mut body).await.is_none());
    assert_eq!(metrics.snapshot().panics_total, 1);

    // Oversized trailer `grpc-message` with control characters is sanitized and bounded.
    let (inner_trailer, _, _, _) = make_test_service(TestMode::StreamingOversizedTrailer);
    let mut svc_trailer = ResilienceLayer::new(metrics).layer(inner_trailer);
    let req_trailer = http::Request::builder()
        .uri("/commit_cloud.backend.BackendService/ReadFile")
        .body(())
        .unwrap();
    let mut trailer_body = call_service(&mut svc_trailer, req_trailer)
        .await
        .unwrap()
        .into_body();
    let frame = next_frame(&mut trailer_body).await.unwrap().unwrap();
    let trailers = frame.into_trailers().expect("expected sanitized trailers");
    let raw_msg = trailers.get(GRPC_MESSAGE_HEADER).unwrap().to_str().unwrap();
    assert!(raw_msg.len() <= MAX_GRPC_ERROR_MESSAGE_BYTES);
    assert!(raw_msg.starts_with("%20boom%20%20Z"));
    assert!(!raw_msg.contains(' '));
    let parsed = tonic::Status::from_header_map(&trailers).unwrap();
    assert!(parsed.message().starts_with(" boom  Z"));
    assert!(parsed.message().ends_with("..."));
}

#[tokio::test]
async fn resilience_layer_propagates_deadline_and_fails_fast_when_expired() {
    let metrics = ServerMetrics::new();

    // Active timeout propagates into both synchronous `call()` and polled future.
    let (inner, in_call, in_fut, _) = make_test_service(TestMode::Ok);
    let mut svc = ResilienceLayer::new(metrics.clone()).layer(inner);
    let req = http::Request::builder()
        .uri("/commit_cloud.backend.BackendService/ReadCommit")
        .header(GRPC_TIMEOUT_HEADER, "5S")
        .body(())
        .unwrap();
    let resp = call_service(&mut svc, req).await.unwrap();
    assert_eq!(
        resp.headers()
            .get("grpc-status")
            .and_then(|v| v.to_str().ok()),
        Some("0")
    );
    assert!(in_call.load(Ordering::SeqCst));
    assert!(in_fut.load(Ordering::SeqCst));

    // Zero timeout fails fast with DEADLINE_EXCEEDED without invoking inner service.
    let (inner_exp, in_call_exp, in_fut_exp, _) = make_test_service(TestMode::SyncPanic);
    let mut svc_exp = ResilienceLayer::new(metrics.clone()).layer(inner_exp);
    let expired_req = http::Request::builder()
        .uri("/commit_cloud.backend.BackendService/ReadCommit")
        .header(GRPC_TIMEOUT_HEADER, "0m")
        .body(())
        .unwrap();
    let expired_resp = call_service(&mut svc_exp, expired_req).await.unwrap();
    let status = tonic::Status::from_header_map(expired_resp.headers()).unwrap();
    assert_eq!(status.code(), tonic::Code::DeadlineExceeded);
    assert!(!in_call_exp.load(Ordering::SeqCst));
    assert!(!in_fut_exp.load(Ordering::SeqCst));
    assert_eq!(metrics.snapshot().panics_total, 0);

    // Oversized outgoing grpc-message header is sanitized and bounded.
    let (inner_err, _, _, _) = make_test_service(TestMode::OversizedError);
    let mut svc_err = ResilienceLayer::new(metrics).layer(inner_err);
    let err_req = http::Request::builder()
        .uri("/commit_cloud.backend.BackendService/ReadCommit")
        .body(())
        .unwrap();
    let err_resp = call_service(&mut svc_err, err_req).await.unwrap();
    let err_hdr = err_resp
        .headers()
        .get(GRPC_MESSAGE_HEADER)
        .unwrap()
        .as_bytes();
    assert!(err_hdr.len() <= MAX_GRPC_ERROR_MESSAGE_BYTES);
    let err_status = tonic::Status::from_header_map(err_resp.headers()).unwrap();
    assert!(err_status.message().starts_with("bad A"));
    assert!(err_status.message().ends_with("..."));
}

#[tokio::test]
async fn run_with_rpc_deadline_fails_fast_when_expired_and_aborts_on_timeout() {
    let expired = Instant::now();
    tokio::time::sleep(Duration::from_millis(2)).await;
    let err = with_rpc_deadline(Some(expired), async {
        run_with_rpc_deadline("test op", async { Ok::<(), StoreError>(()) }).await
    })
    .await
    .unwrap_err();
    assert!(matches!(err, StoreError::DeadlineExceeded(_)));

    let short = Instant::now().checked_add(Duration::from_millis(20));
    let err = with_rpc_deadline(short, async {
        run_with_rpc_deadline("slow op", async {
            tokio::time::sleep(Duration::from_secs(5)).await;
            Ok::<(), StoreError>(())
        })
        .await
    })
    .await
    .unwrap_err();
    assert!(matches!(err, StoreError::DeadlineExceeded(_)));
}

#[tokio::test]
async fn resilience_body_enforces_mid_stream_deadline_and_terminates_after_inner_trailers() {
    let metrics = ServerMetrics::new();

    // A stalling streaming body under a short timeout emits its first data chunk, then
    // terminates with grpc-status=4 (DEADLINE_EXCEEDED) once the deadline elapses.
    let (inner_stall, _, _, _) = make_test_service(TestMode::StreamingStallBody);
    let mut svc_stall = ResilienceLayer::new(metrics.clone()).layer(inner_stall);
    let req = http::Request::builder()
        .uri("/commit_cloud.backend.BackendService/ReadFile")
        .header(GRPC_TIMEOUT_HEADER, "40m")
        .body(())
        .unwrap();
    let mut body = call_service(&mut svc_stall, req).await.unwrap().into_body();
    let first = next_frame(&mut body).await.unwrap().unwrap();
    assert_eq!(
        first.into_data().unwrap(),
        Bytes::from_static(b"first-chunk")
    );

    let second = next_frame(&mut body).await.unwrap().unwrap();
    let trailers = second.into_trailers().expect("expected deadline trailers");
    assert_eq!(
        trailers.get("grpc-status").and_then(|v| v.to_str().ok()),
        Some("4")
    );
    let status = tonic::Status::from_header_map(&trailers).unwrap();
    assert_eq!(status.code(), tonic::Code::DeadlineExceeded);
    assert_eq!(status.message(), "request deadline exceeded");
    assert!(next_frame(&mut body).await.is_none());

    // Once inner yields a terminal trailers frame, ResilienceBody drops inner and never polls it again.
    let (inner_tr, _, _, _) = make_test_service(TestMode::StreamingTrailerThenPanic);
    let mut svc_tr = ResilienceLayer::new(metrics.clone()).layer(inner_tr);
    let req_tr = http::Request::builder()
        .uri("/commit_cloud.backend.BackendService/ReadFile")
        .body(())
        .unwrap();
    let mut tr_body = call_service(&mut svc_tr, req_tr).await.unwrap().into_body();
    let tr_frame = next_frame(&mut tr_body).await.unwrap().unwrap();
    let tr_hdrs = tr_frame.into_trailers().unwrap();
    assert_eq!(
        tr_hdrs.get("grpc-status").and_then(|v| v.to_str().ok()),
        Some("0")
    );
    assert!(next_frame(&mut tr_body).await.is_none());
    assert_eq!(metrics.snapshot().panics_total, 0);
}

#[tokio::test]
async fn resilience_layer_enforces_strictest_duplicate_grpc_timeout_on_inner_future() {
    let metrics = ServerMetrics::new();
    let (inner, _, _, _) = make_test_service(TestMode::SlowPendingFuture);
    let mut svc = ResilienceLayer::new(metrics.clone()).layer(inner);
    let req = http::Request::builder()
        .uri("/commit_cloud.backend.BackendService/ReadCommit")
        .header(GRPC_TIMEOUT_HEADER, "5S")
        .header(GRPC_TIMEOUT_HEADER, "30m")
        .body(())
        .unwrap();
    let start = Instant::now();
    let resp = call_service(&mut svc, req).await.unwrap();
    assert!(
        start.elapsed() < Duration::from_secs(2),
        "strictest duplicate grpc-timeout must abort slow inner future promptly"
    );
    let status = tonic::Status::from_header_map(resp.headers()).unwrap();
    assert_eq!(status.code(), tonic::Code::DeadlineExceeded);
    assert_eq!(metrics.snapshot().panics_total, 0);
}

#[tokio::test]
async fn resilience_body_guards_trait_methods_and_wire_bounds_errors_and_duplicate_headers() {
    let metrics = ServerMetrics::new();

    // Panics in `is_end_stream` and `size_hint` are caught without double-counting, and the
    // subsequent `poll_frame` emits a terminal INTERNAL trailer.
    let (inner_trait, _, _, _) = make_test_service(TestMode::StreamingTraitMethodPanic);
    let mut svc_trait = ResilienceLayer::new(metrics.clone()).layer(inner_trait);
    let req_trait = http::Request::builder()
        .uri("/commit_cloud.backend.BackendService/ReadFile")
        .body(())
        .unwrap();
    let mut trait_body = call_service(&mut svc_trait, req_trait)
        .await
        .unwrap()
        .into_body();
    assert!(!trait_body.is_end_stream());
    assert_eq!(metrics.snapshot().panics_total, 1);
    let _ = trait_body.size_hint();
    assert_eq!(metrics.snapshot().panics_total, 1);
    let frame = next_frame(&mut trait_body).await.unwrap().unwrap();
    let trailers = frame
        .into_trailers()
        .expect("expected terminal INTERNAL trailer");
    assert_eq!(
        trailers.get("grpc-status").and_then(|v| v.to_str().ok()),
        Some("13")
    );
    assert!(next_frame(&mut trait_body).await.is_none());
    assert_eq!(metrics.snapshot().panics_total, 1);

    // Percent-encoded wire length of sanitized spaces/emojis stays within MAX_GRPC_ERROR_MESSAGE_BYTES.
    for raw in [" ".repeat(1000), "🚀".repeat(400)] {
        let sanitized = sanitize_grpc_error_message(&raw);
        let http_resp = tonic::Status::invalid_argument(sanitized).into_http();
        let hdr = http_resp
            .headers()
            .get(GRPC_MESSAGE_HEADER)
            .unwrap()
            .as_bytes();
        assert!(
            hdr.len() <= MAX_GRPC_ERROR_MESSAGE_BYTES,
            "percent-encoded wire header exceeded limit: {}",
            hdr.len()
        );
    }

    // Duplicate `grpc-message` headers collapse into a single wire-bounded header.
    let mut headers = HeaderMap::new();
    headers.append(
        GRPC_MESSAGE_HEADER,
        HeaderValue::from_str(&"A".repeat(1500)).unwrap(),
    );
    headers.append(
        GRPC_MESSAGE_HEADER,
        HeaderValue::from_str(&"B".repeat(1500)).unwrap(),
    );
    sanitize_response_grpc_message(&mut headers);
    let all_vals: Vec<_> = headers.get_all(GRPC_MESSAGE_HEADER).iter().collect();
    assert_eq!(all_vals.len(), 1);
    assert!(all_vals[0].as_bytes().len() <= MAX_GRPC_ERROR_MESSAGE_BYTES);

    // `ResilienceBody::poll_frame` returning `Err(status)` with oversized multi-byte message
    // emits a wire-bounded `grpc-message` header.
    let (inner_err, _, _, _) = make_test_service(TestMode::StreamingErrStatusOversized);
    let mut svc_err = ResilienceLayer::new(metrics).layer(inner_err);
    let req_err = http::Request::builder()
        .uri("/commit_cloud.backend.BackendService/ReadFile")
        .body(())
        .unwrap();
    let mut err_body = call_service(&mut svc_err, req_err)
        .await
        .unwrap()
        .into_body();
    let err_status = next_frame(&mut err_body)
        .await
        .unwrap()
        .expect_err("expected Err(Status)");
    let err_http = err_status.into_http();
    let err_hdr = err_http
        .headers()
        .get(GRPC_MESSAGE_HEADER)
        .unwrap()
        .as_bytes();
    assert!(err_hdr.len() <= MAX_GRPC_ERROR_MESSAGE_BYTES);
}

#[tokio::test]
async fn spawn_blob_stream_producer_catches_panics_and_enforces_deadline() {
    let metrics = ServerMetrics::new();

    // Producer panic increments `panics_total` and emits `Err(StoreError::Backend)` instead of
    // silently closing the stream with truncation.
    let (tx_panic, mut rx_panic) = tokio::sync::mpsc::channel(4);
    with_rpc_context(None, Some(metrics.clone()), async move {
        spawn_blob_stream_producer("test panic stream", tx_panic, |tx| async move {
            let _ = tx.send(Ok(Bytes::from_static(b"part-1"))).await;
            panic!("secret stream panic payload");
        });
    })
    .await;
    assert_eq!(
        rx_panic.recv().await.unwrap().unwrap(),
        Bytes::from_static(b"part-1")
    );
    let err = rx_panic
        .recv()
        .await
        .expect("producer panic must send error before closing")
        .unwrap_err();
    assert!(matches!(err, StoreError::Backend(_)));
    let status = tonic::Status::from(err);
    assert_eq!(status.code(), tonic::Code::Internal);
    assert!(!status.message().contains("secret stream panic payload"));
    assert_eq!(metrics.snapshot().panics_total, 1);

    // Producer stalling past `RPC_DEADLINE` emits `Err(StoreError::DeadlineExceeded)`.
    let (tx_dl, mut rx_dl) = tokio::sync::mpsc::channel(4);
    let short = Instant::now().checked_add(Duration::from_millis(30));
    with_rpc_context(short, Some(metrics), async move {
        spawn_blob_stream_producer("test deadline stream", tx_dl, |_tx| async move {
            tokio::time::sleep(Duration::from_secs(5)).await;
        });
    })
    .await;
    let dl_err = rx_dl
        .recv()
        .await
        .expect("deadline expiry must emit DeadlineExceeded")
        .unwrap_err();
    assert!(matches!(dl_err, StoreError::DeadlineExceeded(_)));
}

#[tokio::test]
async fn resilience_body_catches_panicking_inner_drop_on_terminate_and_early_drop() {
    // Inner body panicking on Drop during `terminate()` (EOF) is caught.
    let metrics_eof = ServerMetrics::new();
    let (inner_eof, _, _, _) = make_test_service(TestMode::StreamingDropPanic);
    let mut svc_eof = ResilienceLayer::new(metrics_eof.clone()).layer(inner_eof);
    let req_eof = http::Request::builder()
        .uri("/commit_cloud.backend.BackendService/ReadFile")
        .body(())
        .unwrap();
    let mut body_eof = call_service(&mut svc_eof, req_eof)
        .await
        .unwrap()
        .into_body();
    assert!(next_frame(&mut body_eof).await.is_none());
    drop(body_eof);
    assert_eq!(metrics_eof.snapshot().panics_total, 1);

    // Inner body panicking on early `Drop` (before stream completion) is caught.
    let metrics_drop = ServerMetrics::new();
    let (inner_drop, _, _, _) = make_test_service(TestMode::StreamingDropPanic);
    let mut svc_drop = ResilienceLayer::new(metrics_drop.clone()).layer(inner_drop);
    let req_drop = http::Request::builder()
        .uri("/commit_cloud.backend.BackendService/ReadFile")
        .body(())
        .unwrap();
    let body_drop = call_service(&mut svc_drop, req_drop)
        .await
        .unwrap()
        .into_body();
    drop(body_drop);
    assert_eq!(metrics_drop.snapshot().panics_total, 1);
}

#[tokio::test]
async fn spawn_blob_stream_producer_fails_fast_when_deadline_already_expired() {
    let (tx, mut rx) = tokio::sync::mpsc::channel(8);
    let producer_called = Arc::new(AtomicBool::new(false));
    let called_clone = Arc::clone(&producer_called);
    let expired = Instant::now()
        .checked_sub(Duration::from_millis(10))
        .unwrap_or_else(Instant::now);

    with_rpc_deadline(Some(expired), async move {
        spawn_blob_stream_producer("expired inline stream", tx, move |tx| async move {
            called_clone.store(true, Ordering::SeqCst);
            let _ = tx.send(Ok(Bytes::from_static(b"must-not-emit"))).await;
        });
    })
    .await;

    let first = rx
        .recv()
        .await
        .expect("already-expired stream must immediately emit DeadlineExceeded");
    assert!(
        matches!(first, Err(StoreError::DeadlineExceeded(_))),
        "expected immediate DeadlineExceeded, got {first:?}"
    );
    assert!(
        rx.recv().await.is_none(),
        "stream must close immediately after DeadlineExceeded"
    );
    assert!(
        !producer_called.load(Ordering::SeqCst),
        "producer must not be invoked when RPC deadline already expired"
    );
}

#[test]
fn client_timeout_lead_margin_matches_boundary_spec() {
    assert_eq!(client_timeout_lead_margin(Duration::ZERO), Duration::ZERO);
    assert_eq!(
        client_timeout_lead_margin(Duration::from_nanos(1)),
        Duration::ZERO
    );
    assert_eq!(
        client_timeout_lead_margin(Duration::from_millis(2)),
        Duration::ZERO
    );
    assert_eq!(
        client_timeout_lead_margin(Duration::from_millis(3)),
        Duration::from_millis(1)
    );
    assert_eq!(
        client_timeout_lead_margin(Duration::from_millis(10)),
        Duration::from_millis(1)
    );
    assert_eq!(
        client_timeout_lead_margin(Duration::from_millis(100)),
        Duration::from_millis(10)
    );
    assert_eq!(
        client_timeout_lead_margin(Duration::from_millis(250)),
        Duration::from_millis(25)
    );
    assert_eq!(
        client_timeout_lead_margin(Duration::from_secs(60)),
        Duration::from_millis(25)
    );
}

#[tokio::test]
async fn resilience_layer_enforces_server_default_unary_and_streaming_timeouts() {
    let metrics = ServerMetrics::new();

    // Unary RPC without `grpc-timeout` times out at the server default unary timeout, while
    // `ReadFile` and `WriteFileStream` use the larger streaming default.
    let layer = ResilienceLayer::new(metrics.clone()).with_default_timeouts(
        Some(Duration::from_millis(40)),
        Some(Duration::from_secs(5)),
    );

    let (slow_unary, _, _, _) = make_test_service(TestMode::SlowPendingFuture);
    let mut unary_svc = layer.layer(slow_unary);
    let unary_req = http::Request::builder()
        .uri("/commit_cloud.backend.BackendService/ReadCommit")
        .body(())
        .unwrap();
    let start = Instant::now();
    let unary_resp = call_service(&mut unary_svc, unary_req).await.unwrap();
    assert!(
        start.elapsed() < Duration::from_secs(2),
        "server default unary timeout must abort slow unary RPC promptly"
    );
    let unary_status = tonic::Status::from_header_map(unary_resp.headers()).unwrap();
    assert_eq!(unary_status.code(), tonic::Code::DeadlineExceeded);

    for stream_path in [
        "/commit_cloud.backend.BackendService/ReadFile",
        "/commit_cloud.backend.BackendService/WriteFileStream",
    ] {
        let (delayed, _, _, _) = make_test_service(TestMode::DelayedOk(Duration::from_millis(80)));
        let mut stream_svc = layer.layer(delayed);
        let req = http::Request::builder().uri(stream_path).body(()).unwrap();
        let resp = call_service(&mut stream_svc, req).await.unwrap();
        assert_eq!(
            resp.headers()
                .get("grpc-status")
                .and_then(|v| v.to_str().ok()),
            Some("0"),
            "{stream_path} must use streaming default timeout rather than shorter unary default"
        );
    }

    // Streaming default timeout fires on both `ReadFile` (mid-stream) and `WriteFileStream`
    // (client-streaming handler future) when no `grpc-timeout` header is provided.
    let short_stream_layer = ResilienceLayer::new(metrics.clone()).with_default_timeouts(
        Some(Duration::from_secs(5)),
        Some(Duration::from_millis(40)),
    );

    let (stall_read, _, _, _) = make_test_service(TestMode::StreamingStallBody);
    let mut read_svc = short_stream_layer.layer(stall_read);
    let read_req = http::Request::builder()
        .uri("/commit_cloud.backend.BackendService/ReadFile")
        .body(())
        .unwrap();
    let mut read_body = call_service(&mut read_svc, read_req)
        .await
        .unwrap()
        .into_body();
    let first = next_frame(&mut read_body).await.unwrap().unwrap();
    assert_eq!(
        first.into_data().unwrap(),
        Bytes::from_static(b"first-chunk")
    );
    let trailer = next_frame(&mut read_body)
        .await
        .unwrap()
        .unwrap()
        .into_trailers()
        .expect("expected mid-stream DEADLINE_EXCEEDED trailer");
    assert_eq!(
        tonic::Status::from_header_map(&trailer).unwrap().code(),
        tonic::Code::DeadlineExceeded
    );

    let (slow_write_stream, _, _, _) = make_test_service(TestMode::SlowPendingFuture);
    let mut write_svc = short_stream_layer.layer(slow_write_stream);
    let write_req = http::Request::builder()
        .uri("/commit_cloud.backend.BackendService/WriteFileStream")
        .body(())
        .unwrap();
    let write_start = Instant::now();
    let write_resp = call_service(&mut write_svc, write_req).await.unwrap();
    assert!(write_start.elapsed() < Duration::from_secs(2));
    assert_eq!(
        tonic::Status::from_header_map(write_resp.headers())
            .unwrap()
            .code(),
        tonic::Code::DeadlineExceeded
    );

    // Client `grpc-timeout` longer than server default is capped by the server default.
    let (capped_inner, _, _, _) = make_test_service(TestMode::SlowPendingFuture);
    let mut capped_svc = layer.layer(capped_inner);
    let capped_req = http::Request::builder()
        .uri("/commit_cloud.backend.BackendService/ReadCommit")
        .header(GRPC_TIMEOUT_HEADER, "60S")
        .body(())
        .unwrap();
    let capped_start = Instant::now();
    let capped_resp = call_service(&mut capped_svc, capped_req).await.unwrap();
    assert!(capped_start.elapsed() < Duration::from_secs(2));
    assert_eq!(
        tonic::Status::from_header_map(capped_resp.headers())
            .unwrap()
            .code(),
        tonic::Code::DeadlineExceeded
    );

    // Disabling server defaults (`None` / `Duration::ZERO`) leaves `RPC_DEADLINE` unset when
    // no `grpc-timeout` header is supplied.
    let disabled_layer =
        ResilienceLayer::new(metrics).with_default_timeouts(Some(Duration::ZERO), None);
    let (ok_inner, in_call, in_fut, _) = make_test_service(TestMode::Ok);
    let mut disabled_svc = disabled_layer.layer(ok_inner);
    let no_dl_req = http::Request::builder()
        .uri("/commit_cloud.backend.BackendService/ReadCommit")
        .body(())
        .unwrap();
    let no_dl_resp = call_service(&mut disabled_svc, no_dl_req).await.unwrap();
    assert_eq!(
        no_dl_resp
            .headers()
            .get("grpc-status")
            .and_then(|v| v.to_str().ok()),
        Some("0")
    );
    assert!(!in_call.load(Ordering::SeqCst));
    assert!(!in_fut.load(Ordering::SeqCst));
}

#[tokio::test]
async fn loopback_tonic_server_returns_deadline_exceeded_not_cancelled_for_client_and_default_timeouts()
 {
    use cc_common::workspace::workspace_service_client::WorkspaceServiceClient;
    use cc_common::workspace::workspace_service_server::{
        WorkspaceService, WorkspaceServiceServer,
    };
    use cc_common::workspace::{
        CheckWorkingCopyChangesRequest, CheckWorkingCopyChangesResponse, DeleteWorkspaceRequest,
        DeleteWorkspaceResponse, GetWorkspaceRequest, GetWorkspaceResponse, ListWorkspacesRequest,
        ListWorkspacesResponse, UpdateWorkspaceRequest, UpdateWorkspaceResponse,
    };

    struct SlowWorkspaceService;

    #[tonic::async_trait]
    impl WorkspaceService for SlowWorkspaceService {
        async fn get_workspace(
            &self,
            _request: tonic::Request<GetWorkspaceRequest>,
        ) -> Result<tonic::Response<GetWorkspaceResponse>, tonic::Status> {
            tokio::time::sleep(Duration::from_secs(5)).await;
            Ok(tonic::Response::new(GetWorkspaceResponse {
                workspace: None,
            }))
        }

        async fn update_workspace(
            &self,
            _request: tonic::Request<UpdateWorkspaceRequest>,
        ) -> Result<tonic::Response<UpdateWorkspaceResponse>, tonic::Status> {
            Err(tonic::Status::unimplemented("unused"))
        }

        async fn list_workspaces(
            &self,
            _request: tonic::Request<ListWorkspacesRequest>,
        ) -> Result<tonic::Response<ListWorkspacesResponse>, tonic::Status> {
            Err(tonic::Status::unimplemented("unused"))
        }

        async fn check_working_copy_changes(
            &self,
            _request: tonic::Request<CheckWorkingCopyChangesRequest>,
        ) -> Result<tonic::Response<CheckWorkingCopyChangesResponse>, tonic::Status> {
            Err(tonic::Status::unimplemented("unused"))
        }

        async fn delete_workspace(
            &self,
            _request: tonic::Request<DeleteWorkspaceRequest>,
        ) -> Result<tonic::Response<DeleteWorkspaceResponse>, tonic::Status> {
            Err(tonic::Status::unimplemented("unused"))
        }
    }

    // 1. Client `grpc-timeout` beats Tonic 0.12's outer `GrpcTimeout` via the lead margin and
    // returns `DEADLINE_EXCEEDED` (never `CANCELLED`), echoing `x-request-id`.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let incoming = tokio_stream::wrappers::TcpListenerStream::new(listener);
    let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();

    let server_task = tokio::spawn(async move {
        tonic::transport::Server::builder()
            .layer(ResilienceLayer::new(ServerMetrics::new()))
            .add_service(WorkspaceServiceServer::new(SlowWorkspaceService))
            .serve_with_incoming_shutdown(incoming, async move {
                let _ = shutdown_rx.await;
            })
            .await
            .unwrap();
    });

    let mut client = WorkspaceServiceClient::connect(format!("http://{addr}"))
        .await
        .unwrap();
    let mut req = tonic::Request::new(GetWorkspaceRequest {
        repo_id: "r".to_string(),
        workspace_name: "default".to_string(),
    });
    req.set_timeout(Duration::from_millis(250));
    req.metadata_mut()
        .insert(REQUEST_ID_HEADER, "loopback-client-dl-1".parse().unwrap());

    let status = client
        .get_workspace(req)
        .await
        .expect_err("slow RPC must time out");
    assert_eq!(
        status.code(),
        tonic::Code::DeadlineExceeded,
        "ResilienceLayer lead margin must return DEADLINE_EXCEEDED rather than Tonic CANCELLED; got {status:?}"
    );
    assert_eq!(
        status
            .metadata()
            .get(REQUEST_ID_HEADER)
            .and_then(|v| v.to_str().ok()),
        Some("loopback-client-dl-1")
    );
    let _ = shutdown_tx.send(());
    server_task.await.unwrap();

    // 2. Server default unary timeout also fires cleanly over loopback without `grpc-timeout`
    // and returns `DEADLINE_EXCEEDED` with a generated UUIDv4 `x-request-id`.
    let listener2 = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr2 = listener2.local_addr().unwrap();
    let incoming2 = tokio_stream::wrappers::TcpListenerStream::new(listener2);
    let (shutdown_tx2, shutdown_rx2) = tokio::sync::oneshot::channel::<()>();

    let server_task2 = tokio::spawn(async move {
        tonic::transport::Server::builder()
            .layer(
                ResilienceLayer::new(ServerMetrics::new()).with_default_timeouts(
                    Some(Duration::from_millis(80)),
                    Some(Duration::from_secs(5)),
                ),
            )
            .add_service(WorkspaceServiceServer::new(SlowWorkspaceService))
            .serve_with_incoming_shutdown(incoming2, async move {
                let _ = shutdown_rx2.await;
            })
            .await
            .unwrap();
    });

    let mut client2 = WorkspaceServiceClient::connect(format!("http://{addr2}"))
        .await
        .unwrap();
    let default_status = client2
        .get_workspace(tonic::Request::new(GetWorkspaceRequest {
            repo_id: "r".to_string(),
            workspace_name: "default".to_string(),
        }))
        .await
        .expect_err("slow RPC must hit server default unary timeout");
    assert_eq!(
        default_status.code(),
        tonic::Code::DeadlineExceeded,
        "server default timeout must return DEADLINE_EXCEEDED, got {default_status:?}"
    );
    let gen_id = default_status
        .metadata()
        .get(REQUEST_ID_HEADER)
        .and_then(|v| v.to_str().ok())
        .expect("timeout response must include generated x-request-id");
    let parsed_uuid = uuid::Uuid::parse_str(gen_id).expect("generated x-request-id must be UUID");
    assert_eq!(parsed_uuid.get_version(), Some(uuid::Version::Random));
    let _ = shutdown_tx2.send(());
    server_task2.await.unwrap();
}

#[tokio::test]
async fn resilience_layer_propagates_sanitizes_and_traces_x_request_id_across_all_responses() {
    use std::sync::Mutex;
    use tracing::instrument::WithSubscriber as _;
    use tracing_subscriber::layer::SubscriberExt as _;

    #[derive(Clone, Default)]
    struct BufWriter(Arc<Mutex<Vec<u8>>>);
    struct Guard(Arc<Mutex<Vec<u8>>>);
    impl std::io::Write for Guard {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(buf);
            Ok(buf.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for BufWriter {
        type Writer = Guard;
        fn make_writer(&'a self) -> Self::Writer {
            Guard(Arc::clone(&self.0))
        }
    }

    let metrics = ServerMetrics::new();

    // Valid incoming `x-request-id` (1..=128 ASCII `[A-Za-z0-9._:/-]`) propagates verbatim on
    // normal, error, load-shedding, expired, timeout, and panic responses.
    let max_valid_id = "A".repeat(MAX_REQUEST_ID_BYTES);
    let allowed_chars_id = "req_09:proj/a.b-c";
    for (mode, id, timeout_hdr) in [
        (TestMode::Ok, allowed_chars_id, None),
        (TestMode::Ok, max_valid_id.as_str(), None),
        (TestMode::OversizedError, "err-id-1", None),
        (TestMode::LoadShedUnavailable, "shed-id-1", None),
        (TestMode::SyncPanic, "sync-panic-id", None),
        (TestMode::AsyncPanic, "async-panic-id", None),
        (TestMode::PollReadyPanic, "poll-ready-panic-id", None),
        (TestMode::Ok, "expired-id", Some("0m")),
        (TestMode::SlowPendingFuture, "timeout-id", Some("30m")),
    ] {
        let (inner, _, _, _) = make_test_service(mode);
        let mut svc = ResilienceLayer::new(metrics.clone()).layer(inner);
        let mut builder = http::Request::builder()
            .uri("/commit_cloud.backend.BackendService/ReadCommit")
            .header(REQUEST_ID_HEADER, id);
        if let Some(t) = timeout_hdr {
            builder = builder.header(GRPC_TIMEOUT_HEADER, t);
        }
        let resp = call_service(&mut svc, builder.body(()).unwrap())
            .await
            .unwrap();
        assert_eq!(
            resp.headers()
                .get(REQUEST_ID_HEADER)
                .and_then(|v| v.to_str().ok()),
            Some(id),
            "expected valid x-request-id {id:?} to propagate"
        );
    }

    // Missing or invalid `x-request-id` headers are replaced with a fresh UUIDv4.
    let too_long = "a".repeat(MAX_REQUEST_ID_BYTES + 1);
    let invalid_values: Vec<HeaderValue> = vec![
        HeaderValue::from_static(""),
        HeaderValue::from_static("has space"),
        HeaderValue::from_static("bad?char"),
        HeaderValue::from_static("semi;colon"),
        HeaderValue::from_str(&too_long).unwrap(),
        HeaderValue::from_bytes(&[0x61, 0xff, 0x62]).unwrap(),
    ];
    for bad in invalid_values {
        let (inner, _, _, _) = make_test_service(TestMode::Ok);
        let mut svc = ResilienceLayer::new(metrics.clone()).layer(inner);
        let req = http::Request::builder()
            .uri("/commit_cloud.backend.BackendService/ReadCommit")
            .header(REQUEST_ID_HEADER, bad.clone())
            .body(())
            .unwrap();
        let resp = call_service(&mut svc, req).await.unwrap();
        let echoed = resp
            .headers()
            .get(REQUEST_ID_HEADER)
            .and_then(|v| v.to_str().ok())
            .expect("invalid x-request-id must be replaced with UUIDv4");
        let parsed = uuid::Uuid::parse_str(echoed)
            .unwrap_or_else(|e| panic!("expected UUIDv4 for {bad:?}, got {echoed:?}: {e}"));
        assert_eq!(parsed.get_version(), Some(uuid::Version::Random));
    }

    // Duplicate `x-request-id` headers are ambiguous and replaced with a fresh UUIDv4.
    let (inner_dup, _, _, _) = make_test_service(TestMode::Ok);
    let mut svc_dup = ResilienceLayer::new(metrics.clone()).layer(inner_dup);
    let resp_dup = call_service(
        &mut svc_dup,
        http::Request::builder()
            .uri("/commit_cloud.backend.BackendService/ReadCommit")
            .header(REQUEST_ID_HEADER, "dup-id-1")
            .header(REQUEST_ID_HEADER, "dup-id-2")
            .body(())
            .unwrap(),
    )
    .await
    .unwrap();
    let dup_id = resp_dup
        .headers()
        .get(REQUEST_ID_HEADER)
        .and_then(|v| v.to_str().ok())
        .expect("duplicate x-request-id must be replaced with UUIDv4");
    assert_ne!(dup_id, "dup-id-1");
    assert_ne!(dup_id, "dup-id-2");
    assert_eq!(
        uuid::Uuid::parse_str(dup_id).unwrap().get_version(),
        Some(uuid::Version::Random)
    );

    // Missing header also generates UUIDv4.
    let (inner_missing, _, _, _) = make_test_service(TestMode::Ok);
    let mut svc_missing = ResilienceLayer::new(metrics.clone()).layer(inner_missing);
    let resp_missing = call_service(
        &mut svc_missing,
        http::Request::builder()
            .uri("/commit_cloud.backend.BackendService/ReadCommit")
            .body(())
            .unwrap(),
    )
    .await
    .unwrap();
    let generated_id = resp_missing
        .headers()
        .get(REQUEST_ID_HEADER)
        .and_then(|v| v.to_str().ok())
        .expect("missing x-request-id must generate UUIDv4");
    assert_eq!(
        uuid::Uuid::parse_str(generated_id).unwrap().get_version(),
        Some(uuid::Version::Random)
    );

    // Streaming synthetic panic/timeout trailers also carry `x-request-id`.
    let (inner_stream_panic, _, _, _) = make_test_service(TestMode::StreamingPanicBody);
    let mut svc_sp = ResilienceLayer::new(metrics.clone()).layer(inner_stream_panic);
    let resp_sp = call_service(
        &mut svc_sp,
        http::Request::builder()
            .uri("/commit_cloud.backend.BackendService/ReadFile")
            .header(REQUEST_ID_HEADER, "stream-panic-req")
            .body(())
            .unwrap(),
    )
    .await
    .unwrap();
    assert_eq!(
        resp_sp
            .headers()
            .get(REQUEST_ID_HEADER)
            .and_then(|v| v.to_str().ok()),
        Some("stream-panic-req")
    );
    let mut sp_body = resp_sp.into_body();
    let _chunk = next_frame(&mut sp_body).await.unwrap().unwrap();
    let sp_trailers = next_frame(&mut sp_body)
        .await
        .unwrap()
        .unwrap()
        .into_trailers()
        .unwrap();
    assert_eq!(
        sp_trailers
            .get(REQUEST_ID_HEADER)
            .and_then(|v| v.to_str().ok()),
        Some("stream-panic-req")
    );

    // `grpc_rpc` tracing span carrying `request_id` and `grpc_path` is active during both
    // `inner_fut` and `ResilienceBody::poll_frame`.
    let buf = BufWriter::default();
    let subscriber = tracing_subscriber::registry().with(
        tracing_subscriber::fmt::layer()
            .with_ansi(false)
            .with_writer(buf.clone()),
    );
    let (inner_trace, _, _, _) = make_test_service(TestMode::TracingEmitStreaming);
    let mut svc_trace = ResilienceLayer::new(metrics).layer(inner_trace);
    async move {
        let req = http::Request::builder()
            .uri("/commit_cloud.backend.BackendService/ReadFile")
            .header(REQUEST_ID_HEADER, "trace-corr-42")
            .body(())
            .unwrap();
        let resp = call_service(&mut svc_trace, req).await.unwrap();
        assert_eq!(
            resp.headers()
                .get(REQUEST_ID_HEADER)
                .and_then(|v| v.to_str().ok()),
            Some("trace-corr-42")
        );
        let mut body = resp.into_body();
        let data = next_frame(&mut body).await.unwrap().unwrap();
        assert_eq!(data.into_data().unwrap(), Bytes::from_static(b"ok"));
        assert!(next_frame(&mut body).await.is_none());
    }
    .with_subscriber(subscriber)
    .await;

    let logs = String::from_utf8(buf.0.lock().unwrap().clone()).unwrap();
    let fut_line = logs
        .lines()
        .find(|l| l.contains("handler_log_inside_fut"))
        .unwrap_or_else(|| panic!("missing handler log in:\n{logs}"));
    assert!(
        fut_line.contains("grpc_rpc")
            && fut_line.contains("request_id=trace-corr-42")
            && fut_line.contains("grpc_path=/commit_cloud.backend.BackendService/ReadFile"),
        "handler log missing grpc_rpc span fields: {fut_line}"
    );
    let body_line = logs
        .lines()
        .find(|l| l.contains("body_log_inside_poll"))
        .unwrap_or_else(|| panic!("missing body poll log in:\n{logs}"));
    assert!(
        body_line.contains("grpc_rpc")
            && body_line.contains("request_id=trace-corr-42")
            && body_line.contains("grpc_path=/commit_cloud.backend.BackendService/ReadFile"),
        "body poll log missing grpc_rpc span fields: {body_line}"
    );
}

#[tokio::test]
async fn health_watch_is_exempt_from_server_default_timeout_but_honors_client_timeout() {
    let metrics = ServerMetrics::new();
    let layer = ResilienceLayer::new(metrics).with_default_timeouts(
        Some(Duration::from_millis(40)),
        Some(Duration::from_millis(40)),
    );

    // Without a client `grpc-timeout`, `/grpc.health.v1.Health/Watch` leaves `RPC_DEADLINE` unset
    // and survives past the short server defaults.
    let (ok_inner, in_call, in_fut, _) = make_test_service(TestMode::Ok);
    let mut watch_svc = layer.layer(ok_inner);
    let watch_req = http::Request::builder()
        .uri("/grpc.health.v1.Health/Watch")
        .body(())
        .unwrap();
    let resp = call_service(&mut watch_svc, watch_req).await.unwrap();
    assert_eq!(
        resp.headers()
            .get("grpc-status")
            .and_then(|v| v.to_str().ok()),
        Some("0")
    );
    assert!(
        !in_call.load(Ordering::SeqCst),
        "Health/Watch must not inherit server default deadline in call()"
    );
    assert!(
        !in_fut.load(Ordering::SeqCst),
        "Health/Watch must not inherit server default deadline in future"
    );

    let (delayed, _, _, _) = make_test_service(TestMode::DelayedOk(Duration::from_millis(80)));
    let mut delayed_watch_svc = layer.layer(delayed);
    let delayed_req = http::Request::builder()
        .uri("/grpc.health.v1.Health/Watch")
        .body(())
        .unwrap();
    let delayed_resp = call_service(&mut delayed_watch_svc, delayed_req)
        .await
        .unwrap();
    assert_eq!(
        delayed_resp
            .headers()
            .get("grpc-status")
            .and_then(|v| v.to_str().ok()),
        Some("0"),
        "Health/Watch must not time out at the 40ms server default"
    );

    // Explicit client `grpc-timeout` is still honored on `/grpc.health.v1.Health/Watch`.
    let (client_dl_inner, in_call_dl, in_fut_dl, _) = make_test_service(TestMode::Ok);
    let mut client_dl_svc = layer.layer(client_dl_inner);
    let client_dl_req = http::Request::builder()
        .uri("/grpc.health.v1.Health/Watch")
        .header(GRPC_TIMEOUT_HEADER, "5S")
        .body(())
        .unwrap();
    let _ = call_service(&mut client_dl_svc, client_dl_req)
        .await
        .unwrap();
    assert!(in_call_dl.load(Ordering::SeqCst));
    assert!(in_fut_dl.load(Ordering::SeqCst));
}

#[tokio::test]
async fn loopback_mid_stream_error_trailers_include_x_request_id() {
    use tonic_health::pb::health_client::HealthClient;
    use tonic_health::pb::health_server::{Health, HealthServer};
    use tonic_health::pb::{HealthCheckRequest, HealthCheckResponse};

    struct MidStreamFailHealth;

    #[tonic::async_trait]
    impl Health for MidStreamFailHealth {
        type WatchStream =
            tokio_stream::wrappers::ReceiverStream<Result<HealthCheckResponse, tonic::Status>>;

        async fn check(
            &self,
            _request: tonic::Request<HealthCheckRequest>,
        ) -> Result<tonic::Response<HealthCheckResponse>, tonic::Status> {
            Ok(tonic::Response::new(HealthCheckResponse { status: 1 }))
        }

        async fn watch(
            &self,
            _request: tonic::Request<HealthCheckRequest>,
        ) -> Result<tonic::Response<Self::WatchStream>, tonic::Status> {
            let (tx, rx) = tokio::sync::mpsc::channel(4);
            tokio::spawn(async move {
                let _ = tx.send(Ok(HealthCheckResponse { status: 1 })).await;
                let _ = tx
                    .send(Err(tonic::Status::internal("mid-stream backend failure")))
                    .await;
            });
            Ok(tonic::Response::new(
                tokio_stream::wrappers::ReceiverStream::new(rx),
            ))
        }
    }

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let incoming = tokio_stream::wrappers::TcpListenerStream::new(listener);
    let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();

    let server_task = tokio::spawn(async move {
        tonic::transport::Server::builder()
            .layer(ResilienceLayer::new(ServerMetrics::new()))
            .add_service(HealthServer::new(MidStreamFailHealth))
            .serve_with_incoming_shutdown(incoming, async move {
                let _ = shutdown_rx.await;
            })
            .await
            .unwrap();
    });

    let channel = tonic::transport::Channel::from_shared(format!("http://{addr}"))
        .unwrap()
        .connect()
        .await
        .unwrap();
    let mut client = HealthClient::new(channel);
    let mut req = tonic::Request::new(HealthCheckRequest {
        service: String::new(),
    });
    req.metadata_mut()
        .insert(REQUEST_ID_HEADER, "midstream-err-id-99".parse().unwrap());

    let resp = client.watch(req).await.unwrap();
    assert_eq!(
        resp.metadata()
            .get(REQUEST_ID_HEADER)
            .and_then(|v| v.to_str().ok()),
        Some("midstream-err-id-99")
    );
    let mut stream = resp.into_inner();
    let first = stream
        .message()
        .await
        .expect("first chunk must succeed")
        .expect("expected initial health frame");
    assert_eq!(first.status, 1);

    let err_status = stream
        .message()
        .await
        .expect_err("second stream item must surface mid-stream Status");
    assert_eq!(err_status.code(), tonic::Code::Internal);
    assert_eq!(err_status.message(), "mid-stream backend failure");
    assert_eq!(
        err_status
            .metadata()
            .get(REQUEST_ID_HEADER)
            .and_then(|v| v.to_str().ok()),
        Some("midstream-err-id-99"),
        "mid-stream Tonic error trailers must include x-request-id"
    );

    let _ = shutdown_tx.send(());
    server_task.await.unwrap();
}
