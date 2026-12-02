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

//! End-to-end integration tests for [`ServerAuthLayer`] over a live `tonic::transport::Server`
//! backed by mock OIDC Discovery/JWKS and Kubernetes `TokenReview` HTTP endpoints.

use std::collections::HashMap;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use aws_lc_rs::encoding::{AsDer, Pkcs8V1Der};
use aws_lc_rs::rand::SystemRandom;
use aws_lc_rs::rsa::{KeyPair as RsaKeyPair, KeySize};
use aws_lc_rs::signature::{ECDSA_P256_SHA256_FIXED_SIGNING, EcdsaKeyPair};
use axum::extract::State;
use axum::http::HeaderMap;
use axum::routing::{get, post};
use axum::{Json, Router};
use base64::Engine as _;
use futures::Stream;
use jj_server::auth::{
    ACTOR_SUB_EXTERNAL_ID_KEY, ACTOR_UID_EXTERNAL_ID_KEY, BearerAuthInterceptor, CallerIdentity,
    CallerKind, K8sTokenReviewConfig, K8sTokenReviewValidator, MAX_AUTH_TOKEN_BYTES,
    OidcAuthConfig, OidcValidator, ServerAuthConfig, ServerAuthLayer,
    apply_commit_actor_attribution, enforce_actor_repo_suffix,
};
use jj_server::hash_utils::verify_or_compute_git_commit_hash;
use jj_server_common::backend::backend_service_client::BackendServiceClient;
use jj_server_common::backend::backend_service_server::{BackendService, BackendServiceServer};
use jj_server_common::backend::{
    Commit, DeleteRepositoryRequest, DeleteRepositoryResponse, ListCommitsRequest,
    ListCommitsResponse, ReadCommitRequest, ReadCommitResponse, ReadFileRequest, ReadFileResponse,
    ReadSymlinkRequest, ReadSymlinkResponse, ReadTreeRequest, ReadTreeResponse,
    RegisterProjectRequest, RegisterProjectResponse, RegisterRepositoryRequest,
    RegisterRepositoryResponse, ResolveChangePrefixRequest, ResolveChangePrefixResponse,
    ResolveCommitPrefixRequest, ResolveCommitPrefixResponse, Signature, Timestamp,
    WriteCommitRequest, WriteCommitResponse, WriteFileChunk, WriteFileRequest, WriteFileResponse,
    WriteSymlinkRequest, WriteSymlinkResponse, WriteTreeRequest, WriteTreeResponse,
};
use jj_server_common::op_store::op_store_service_client::OpStoreServiceClient;
use jj_server_common::op_store::op_store_service_server::{OpStoreService, OpStoreServiceServer};
use jj_server_common::op_store::{
    GetOpHeadsRequest, GetOpHeadsResponse, PublishOperationRequest, PublishOperationResponse,
    ReadOperationRequest, ReadOperationResponse, ReadViewRequest, ReadViewResponse,
    ReconcileOpHeadsRequest, ReconcileOpHeadsResponse, ResolveOperationPrefixRequest,
    ResolveOperationPrefixResponse, UpdateOpHeadsRequest, UpdateOpHeadsResponse,
    WriteOperationRequest, WriteOperationResponse, WriteViewRequest, WriteViewResponse,
};
use jj_server_common::workspace::workspace_service_client::WorkspaceServiceClient;
use jj_server_common::workspace::workspace_service_server::{
    WorkspaceService, WorkspaceServiceServer,
};
use jj_server_common::workspace::{
    CheckWorkingCopyChangesRequest, CheckWorkingCopyChangesResponse, DeleteWorkspaceRequest,
    DeleteWorkspaceResponse, GetWorkspaceRequest, GetWorkspaceResponse, ListWorkspacesRequest,
    ListWorkspacesResponse, UpdateWorkspaceRequest, UpdateWorkspaceResponse, WorkspaceState,
};
use jsonwebtoken::jwk::{Jwk, JwkSet, PublicKeyUse};
use jsonwebtoken::{Algorithm, EncodingKey, Header};
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::transport::{Channel, Endpoint, Server};
use tonic::{Code, Request, Response, Status, Streaming};
use tonic_health::pb::HealthCheckRequest;
use tonic_health::pb::health_client::HealthClient;

struct TestSigningKey {
    kid: String,
    alg: Algorithm,
    encoding_key: EncodingKey,
    jwk: Jwk,
}

impl TestSigningKey {
    fn generate_rs256(kid: &str) -> Self {
        let _ = jsonwebtoken::crypto::aws_lc::DEFAULT_PROVIDER.install_default();
        let kp = RsaKeyPair::generate(KeySize::Rsa2048).expect("RSA-2048 generation");
        let pkcs8: Pkcs8V1Der<'static> = kp.as_der().expect("PKCS#8 DER export");
        let b64 = base64::engine::general_purpose::STANDARD.encode(pkcs8.as_ref());
        let mut pem = String::from("-----BEGIN PRIVATE KEY-----\n");
        for chunk in b64.as_bytes().chunks(64) {
            pem.push_str(std::str::from_utf8(chunk).unwrap());
            pem.push('\n');
        }
        pem.push_str("-----END PRIVATE KEY-----\n");
        let encoding_key = EncodingKey::from_rsa_pem(pem.as_bytes()).expect("RSA EncodingKey");
        let mut jwk =
            Jwk::from_encoding_key(&encoding_key, Algorithm::RS256).expect("RS256 JWK export");
        jwk.common.key_id = Some(kid.to_string());
        jwk.common.public_key_use = Some(PublicKeyUse::Signature);
        Self {
            kid: kid.to_string(),
            alg: Algorithm::RS256,
            encoding_key,
            jwk,
        }
    }

    fn generate_es256(kid: &str) -> Self {
        let _ = jsonwebtoken::crypto::aws_lc::DEFAULT_PROVIDER.install_default();
        let rng = SystemRandom::new();
        let pkcs8 = EcdsaKeyPair::generate_pkcs8(&ECDSA_P256_SHA256_FIXED_SIGNING, &rng)
            .expect("P-256 generation");
        let encoding_key = EncodingKey::from_ec_der(pkcs8.as_ref());
        let mut jwk =
            Jwk::from_encoding_key(&encoding_key, Algorithm::ES256).expect("ES256 JWK export");
        jwk.common.key_id = Some(kid.to_string());
        jwk.common.public_key_use = Some(PublicKeyUse::Signature);
        Self {
            kid: kid.to_string(),
            alg: Algorithm::ES256,
            encoding_key,
            jwk,
        }
    }

    fn sign(&self, claims: &Value) -> String {
        let mut header = Header::new(self.alg);
        header.kid = Some(self.kid.clone());
        jsonwebtoken::encode(&header, claims, &self.encoding_key).expect("sign JWT")
    }

    fn sign_without_kid(&self, claims: &Value) -> String {
        let header = Header::new(self.alg);
        jsonwebtoken::encode(&header, claims, &self.encoding_key).expect("sign JWT")
    }

    fn sign_with_crit(&self, claims: &Value, crit: Vec<String>) -> String {
        let mut header = Header::new(self.alg);
        header.kid = Some(self.kid.clone());
        header.crit = Some(crit);
        jsonwebtoken::encode(&header, claims, &self.encoding_key).expect("sign JWT")
    }
}

fn now_unix_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system clock")
        .as_secs()
}

struct MockOidcState {
    issuer: String,
    jwks_path: RwLock<String>,
    jwks: RwLock<JwkSet>,
    jwks_delay: RwLock<Duration>,
    outage: AtomicBool,
    jwks_fetches: AtomicUsize,
    discovery_fetches: AtomicUsize,
}

struct MockOidcServer {
    issuer: String,
    state: Arc<MockOidcState>,
    _task: tokio::task::JoinHandle<()>,
}

impl MockOidcServer {
    async fn start(initial_keys: Vec<Jwk>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let issuer = format!("http://{addr}");
        let state = Arc::new(MockOidcState {
            issuer: issuer.clone(),
            jwks_path: RwLock::new("/jwks.json".to_string()),
            jwks: RwLock::new(JwkSet { keys: initial_keys }),
            jwks_delay: RwLock::new(Duration::ZERO),
            outage: AtomicBool::new(false),
            jwks_fetches: AtomicUsize::new(0),
            discovery_fetches: AtomicUsize::new(0),
        });
        let serve_jwks = |st: Arc<MockOidcState>, path: &'static str| async move {
            let delay = *st.jwks_delay.read().unwrap();
            if !delay.is_zero() {
                tokio::time::sleep(delay).await;
            }
            if st.outage.load(Ordering::SeqCst) {
                st.jwks_fetches.fetch_add(1, Ordering::SeqCst);
                return (
                    axum::http::StatusCode::SERVICE_UNAVAILABLE,
                    Json(json!({ "error": "jwks unavailable" })),
                );
            }
            let active = st.jwks_path.read().unwrap().clone();
            if active != path {
                return (
                    axum::http::StatusCode::NOT_FOUND,
                    Json(json!({ "error": "retired jwks_uri" })),
                );
            }
            st.jwks_fetches.fetch_add(1, Ordering::SeqCst);
            let jwks = st.jwks.read().unwrap().clone();
            (
                axum::http::StatusCode::OK,
                Json(serde_json::to_value(jwks).unwrap()),
            )
        };
        let app = Router::new()
            .route(
                "/.well-known/openid-configuration",
                get(|State(st): State<Arc<MockOidcState>>| async move {
                    if st.outage.load(Ordering::SeqCst) {
                        let delay = *st.jwks_delay.read().unwrap();
                        if !delay.is_zero() {
                            tokio::time::sleep(delay).await;
                        }
                        st.discovery_fetches.fetch_add(1, Ordering::SeqCst);
                        return (
                            axum::http::StatusCode::SERVICE_UNAVAILABLE,
                            Json(json!({ "error": "discovery unavailable" })),
                        );
                    }
                    st.discovery_fetches.fetch_add(1, Ordering::SeqCst);
                    let path = st.jwks_path.read().unwrap().clone();
                    (
                        axum::http::StatusCode::OK,
                        Json(json!({
                            "issuer": st.issuer,
                            "jwks_uri": format!("{}{}", st.issuer, path),
                        })),
                    )
                }),
            )
            .route(
                "/jwks.json",
                get(move |State(st): State<Arc<MockOidcState>>| serve_jwks(st, "/jwks.json")),
            )
            .route(
                "/jwks-v2.json",
                get(move |State(st): State<Arc<MockOidcState>>| serve_jwks(st, "/jwks-v2.json")),
            )
            .with_state(Arc::clone(&state));
        let task = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        Self {
            issuer,
            state,
            _task: task,
        }
    }

    fn set_keys(&self, keys: Vec<Jwk>) {
        *self.state.jwks.write().unwrap() = JwkSet { keys };
    }

    fn set_jwks_delay(&self, delay: Duration) {
        *self.state.jwks_delay.write().unwrap() = delay;
    }

    fn set_outage(&self, outage: bool) {
        self.state.outage.store(outage, Ordering::SeqCst);
    }

    fn rotate_jwks_path(&self, new_path: &str, keys: Vec<Jwk>) {
        *self.state.jwks.write().unwrap() = JwkSet { keys };
        *self.state.jwks_path.write().unwrap() = new_path.to_string();
    }

    fn jwks_fetches(&self) -> usize {
        self.state.jwks_fetches.load(Ordering::SeqCst)
    }

    fn discovery_fetches(&self) -> usize {
        self.state.discovery_fetches.load(Ordering::SeqCst)
    }
}

struct MockK8sReviewEntry {
    username: String,
    uid: Option<String>,
    required_audience: Option<String>,
    response_audiences: Option<Vec<String>>,
}

/// Builds a compact signed-shape Kubernetes ServiceAccount JWT fixture for mock `TokenReview`
/// tests (without requiring real cluster signing keys).
fn make_k8s_sa_jwt(label: &str) -> String {
    let b64 = |val: &Value| {
        base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(serde_json::to_vec(val).unwrap())
    };
    let header = b64(&json!({"alg": "RS256", "kid": "k8s-test-key"}));
    let payload = b64(&json!({
        "iss": "https://kubernetes.default.svc.cluster.local",
        "aud": ["jj-server"],
        "sub": format!("system:serviceaccount:default:{label}"),
        "jti": label,
    }));
    let sig = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .encode(format!("k8s-sig-{label}").as_bytes());
    format!("{header}.{payload}.{sig}")
}

struct MockK8sState {
    expected_sa_token: RwLock<Option<String>>,
    valid_tokens: RwLock<HashMap<String, MockK8sReviewEntry>>,
    delay: RwLock<Duration>,
    outage: AtomicBool,
    requests: AtomicUsize,
    unauthorized_responses: AtomicUsize,
    last_auth_header: Mutex<Option<String>>,
    last_request_body: Mutex<Option<Value>>,
}

struct MockK8sServer {
    base_url: String,
    state: Arc<MockK8sState>,
    _task: tokio::task::JoinHandle<()>,
}

impl MockK8sServer {
    async fn start(expected_sa_token: Option<String>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let base_url = format!("http://{addr}");
        let state = Arc::new(MockK8sState {
            expected_sa_token: RwLock::new(expected_sa_token),
            valid_tokens: RwLock::new(HashMap::new()),
            delay: RwLock::new(Duration::ZERO),
            outage: AtomicBool::new(false),
            requests: AtomicUsize::new(0),
            unauthorized_responses: AtomicUsize::new(0),
            last_auth_header: Mutex::new(None),
            last_request_body: Mutex::new(None),
        });
        let app = Router::new()
            .route(
                "/apis/authentication.k8s.io/v1/tokenreviews",
                post(
                    |State(st): State<Arc<MockK8sState>>,
                     headers: HeaderMap,
                     Json(body): Json<Value>| async move {
                        st.requests.fetch_add(1, Ordering::SeqCst);
                        let delay = *st.delay.read().unwrap();
                        if !delay.is_zero() {
                            tokio::time::sleep(delay).await;
                        }
                        if st.outage.load(Ordering::SeqCst) {
                            return (
                                axum::http::StatusCode::SERVICE_UNAVAILABLE,
                                Json(json!({ "error": "tokenreview unavailable" })),
                            );
                        }
                        let auth_header = headers
                            .get("authorization")
                            .and_then(|v| v.to_str().ok())
                            .map(str::to_string);
                        *st.last_auth_header.lock().unwrap() = auth_header.clone();
                        *st.last_request_body.lock().unwrap() = Some(body.clone());

                        if let Some(expected) = st.expected_sa_token.read().unwrap().as_deref()
                            && auth_header.as_deref() != Some(&format!("Bearer {expected}"))
                        {
                            st.unauthorized_responses.fetch_add(1, Ordering::SeqCst);
                            return (
                                axum::http::StatusCode::UNAUTHORIZED,
                                Json(json!({ "status": { "authenticated": false } })),
                            );
                        }

                        let api_ok = body.get("apiVersion").and_then(Value::as_str)
                            == Some("authentication.k8s.io/v1");
                        let kind_ok =
                            body.get("kind").and_then(Value::as_str) == Some("TokenReview");
                        let token = body
                            .pointer("/spec/token")
                            .and_then(Value::as_str)
                            .unwrap_or_default();
                        let audiences: Vec<&str> = body
                            .pointer("/spec/audiences")
                            .and_then(Value::as_array)
                            .map(|arr| arr.iter().filter_map(Value::as_str).collect())
                            .unwrap_or_default();

                        if !api_ok || !kind_ok {
                            return (
                                axum::http::StatusCode::BAD_REQUEST,
                                Json(json!({ "status": { "authenticated": false } })),
                            );
                        }

                        let map = st.valid_tokens.read().unwrap();
                        if let Some(entry) = map.get(token) {
                            let aud_ok = match entry.required_audience.as_deref() {
                                Some(req_aud) => audiences.contains(&req_aud),
                                None => true,
                            };
                            if aud_ok {
                                let mut status = json!({
                                    "authenticated": true,
                                    "user": {
                                        "username": entry.username,
                                        "uid": entry.uid,
                                    }
                                });
                                if let Some(resp_auds) = &entry.response_audiences {
                                    status["audiences"] = json!(resp_auds);
                                }
                                return (
                                    axum::http::StatusCode::CREATED,
                                    Json(json!({
                                        "apiVersion": "authentication.k8s.io/v1",
                                        "kind": "TokenReview",
                                        "status": status,
                                    })),
                                );
                            }
                        }

                        (
                            axum::http::StatusCode::CREATED,
                            Json(json!({
                                "apiVersion": "authentication.k8s.io/v1",
                                "kind": "TokenReview",
                                "status": {
                                    "authenticated": false,
                                    "error": "invalid token"
                                }
                            })),
                        )
                    },
                ),
            )
            .with_state(Arc::clone(&state));
        let task = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        Self {
            base_url,
            state,
            _task: task,
        }
    }

    fn register_token(
        &self,
        token: &str,
        username: &str,
        uid: Option<&str>,
        required_audience: Option<&str>,
    ) {
        self.register_token_with_response_audiences(
            token,
            username,
            uid,
            required_audience,
            required_audience.map(|aud| vec![aud.to_string()]),
        );
    }

    fn register_token_with_response_audiences(
        &self,
        token: &str,
        username: &str,
        uid: Option<&str>,
        required_audience: Option<&str>,
        response_audiences: Option<Vec<String>>,
    ) {
        self.state.valid_tokens.write().unwrap().insert(
            token.to_string(),
            MockK8sReviewEntry {
                username: username.to_string(),
                uid: uid.map(str::to_string),
                required_audience: required_audience.map(str::to_string),
                response_audiences,
            },
        );
    }

    fn revoke_token(&self, token: &str) {
        self.state.valid_tokens.write().unwrap().remove(token);
    }

    fn set_delay(&self, delay: Duration) {
        *self.state.delay.write().unwrap() = delay;
    }

    fn set_outage(&self, outage: bool) {
        self.state.outage.store(outage, Ordering::SeqCst);
    }

    fn set_expected_sa_token(&self, token: Option<String>) {
        *self.state.expected_sa_token.write().unwrap() = token;
    }

    fn requests(&self) -> usize {
        self.state.requests.load(Ordering::SeqCst)
    }

    fn unauthorized_responses(&self) -> usize {
        self.state.unauthorized_responses.load(Ordering::SeqCst)
    }
}

/// Captures the `CallerIdentity` injected by `ServerAuthLayer` on every gRPC call.
#[derive(Clone)]
struct SpyServices {
    last_identity: Arc<Mutex<Option<CallerIdentity>>>,
    enforce_repo_suffix: bool,
    read_commit_delay: Arc<Mutex<Duration>>,
}

impl SpyServices {
    fn new(enforce_repo_suffix: bool) -> Self {
        Self {
            last_identity: Arc::new(Mutex::new(None)),
            enforce_repo_suffix,
            read_commit_delay: Arc::new(Mutex::new(Duration::ZERO)),
        }
    }

    fn set_read_commit_delay(&self, delay: Duration) {
        *self.read_commit_delay.lock().unwrap() = delay;
    }

    fn record_identity<T>(&self, req: &Request<T>) -> Option<CallerIdentity> {
        let id = req.extensions().get::<CallerIdentity>().cloned();
        *self.last_identity.lock().unwrap() = id.clone();
        id
    }

    fn take_last_identity(&self) -> Option<CallerIdentity> {
        self.last_identity.lock().unwrap().take()
    }
}

#[tonic::async_trait]
impl BackendService for SpyServices {
    async fn register_project(
        &self,
        req: Request<RegisterProjectRequest>,
    ) -> Result<Response<RegisterProjectResponse>, Status> {
        self.record_identity(&req);
        Ok(Response::new(RegisterProjectResponse {
            project_id: "proj".to_string(),
        }))
    }

    async fn register_repository(
        &self,
        req: Request<RegisterRepositoryRequest>,
    ) -> Result<Response<RegisterRepositoryResponse>, Status> {
        let id = self.record_identity(&req);
        let repo_id = req
            .get_ref()
            .repo_id
            .clone()
            .unwrap_or_else(|| "default".to_string());
        enforce_actor_repo_suffix(id.as_ref(), self.enforce_repo_suffix, &repo_id)?;
        Ok(Response::new(RegisterRepositoryResponse {
            repo_id,
            project_id: "proj".to_string(),
        }))
    }

    async fn delete_repository(
        &self,
        req: Request<DeleteRepositoryRequest>,
    ) -> Result<Response<DeleteRepositoryResponse>, Status> {
        let id = self.record_identity(&req);
        enforce_actor_repo_suffix(
            id.as_ref(),
            self.enforce_repo_suffix,
            &req.get_ref().repo_id,
        )?;
        Ok(Response::new(DeleteRepositoryResponse { existed: true }))
    }

    async fn read_commit(
        &self,
        req: Request<ReadCommitRequest>,
    ) -> Result<Response<ReadCommitResponse>, Status> {
        self.record_identity(&req);
        let delay = *self.read_commit_delay.lock().unwrap();
        if !delay.is_zero() {
            tokio::time::sleep(delay).await;
        }
        Ok(Response::new(ReadCommitResponse { commit: None }))
    }

    async fn write_commit(
        &self,
        req: Request<WriteCommitRequest>,
    ) -> Result<Response<WriteCommitResponse>, Status> {
        let id = self.record_identity(&req);
        let mut commit = req
            .into_inner()
            .commit
            .ok_or_else(|| Status::invalid_argument("missing commit"))?;
        apply_commit_actor_attribution(id.as_ref(), &mut commit);
        let commit_id =
            verify_or_compute_git_commit_hash(&mut commit).map_err(Status::invalid_argument)?;
        Ok(Response::new(WriteCommitResponse { commit_id }))
    }

    async fn list_commits(
        &self,
        req: Request<ListCommitsRequest>,
    ) -> Result<Response<ListCommitsResponse>, Status> {
        self.record_identity(&req);
        Ok(Response::new(ListCommitsResponse::default()))
    }

    async fn resolve_commit_prefix(
        &self,
        req: Request<ResolveCommitPrefixRequest>,
    ) -> Result<Response<ResolveCommitPrefixResponse>, Status> {
        self.record_identity(&req);
        Ok(Response::new(ResolveCommitPrefixResponse::default()))
    }

    async fn resolve_change_prefix(
        &self,
        req: Request<ResolveChangePrefixRequest>,
    ) -> Result<Response<ResolveChangePrefixResponse>, Status> {
        self.record_identity(&req);
        Ok(Response::new(ResolveChangePrefixResponse::default()))
    }

    async fn read_tree(
        &self,
        req: Request<ReadTreeRequest>,
    ) -> Result<Response<ReadTreeResponse>, Status> {
        self.record_identity(&req);
        Ok(Response::new(ReadTreeResponse::default()))
    }

    async fn write_tree(
        &self,
        req: Request<WriteTreeRequest>,
    ) -> Result<Response<WriteTreeResponse>, Status> {
        self.record_identity(&req);
        Ok(Response::new(WriteTreeResponse::default()))
    }

    type ReadFileStream = Pin<Box<dyn Stream<Item = Result<ReadFileResponse, Status>> + Send>>;

    async fn read_file(
        &self,
        req: Request<ReadFileRequest>,
    ) -> Result<Response<Self::ReadFileStream>, Status> {
        self.record_identity(&req);
        Ok(Response::new(Box::pin(tokio_stream::empty())))
    }

    async fn write_file(
        &self,
        req: Request<WriteFileRequest>,
    ) -> Result<Response<WriteFileResponse>, Status> {
        self.record_identity(&req);
        Ok(Response::new(WriteFileResponse::default()))
    }

    async fn write_file_stream(
        &self,
        req: Request<Streaming<WriteFileChunk>>,
    ) -> Result<Response<WriteFileResponse>, Status> {
        self.record_identity(&req);
        Ok(Response::new(WriteFileResponse::default()))
    }

    async fn read_symlink(
        &self,
        req: Request<ReadSymlinkRequest>,
    ) -> Result<Response<ReadSymlinkResponse>, Status> {
        self.record_identity(&req);
        Ok(Response::new(ReadSymlinkResponse::default()))
    }

    async fn write_symlink(
        &self,
        req: Request<WriteSymlinkRequest>,
    ) -> Result<Response<WriteSymlinkResponse>, Status> {
        self.record_identity(&req);
        Ok(Response::new(WriteSymlinkResponse::default()))
    }

    async fn write_files(
        &self,
        _request: tonic::Request<jj_server_common::backend::WriteFilesRequest>,
    ) -> Result<tonic::Response<jj_server_common::backend::WriteFilesResponse>, tonic::Status> {
        Err(tonic::Status::unimplemented("unused"))
    }

    async fn batch_write(
        &self,
        _request: tonic::Request<jj_server_common::backend::BatchWriteRequest>,
    ) -> Result<tonic::Response<jj_server_common::backend::BatchWriteResponse>, tonic::Status> {
        Err(tonic::Status::unimplemented("unused"))
    }
}

#[tonic::async_trait]
impl OpStoreService for SpyServices {
    async fn read_operation(
        &self,
        req: Request<ReadOperationRequest>,
    ) -> Result<Response<ReadOperationResponse>, Status> {
        self.record_identity(&req);
        Ok(Response::new(ReadOperationResponse::default()))
    }

    async fn write_operation(
        &self,
        req: Request<WriteOperationRequest>,
    ) -> Result<Response<WriteOperationResponse>, Status> {
        self.record_identity(&req);
        Ok(Response::new(WriteOperationResponse::default()))
    }

    async fn resolve_operation_prefix(
        &self,
        req: Request<ResolveOperationPrefixRequest>,
    ) -> Result<Response<ResolveOperationPrefixResponse>, Status> {
        self.record_identity(&req);
        Ok(Response::new(ResolveOperationPrefixResponse::default()))
    }

    async fn read_view(
        &self,
        req: Request<ReadViewRequest>,
    ) -> Result<Response<ReadViewResponse>, Status> {
        self.record_identity(&req);
        Ok(Response::new(ReadViewResponse::default()))
    }

    async fn write_view(
        &self,
        req: Request<WriteViewRequest>,
    ) -> Result<Response<WriteViewResponse>, Status> {
        self.record_identity(&req);
        Ok(Response::new(WriteViewResponse::default()))
    }

    async fn get_op_heads(
        &self,
        req: Request<GetOpHeadsRequest>,
    ) -> Result<Response<GetOpHeadsResponse>, Status> {
        self.record_identity(&req);
        Ok(Response::new(GetOpHeadsResponse::default()))
    }

    async fn update_op_heads(
        &self,
        req: Request<UpdateOpHeadsRequest>,
    ) -> Result<Response<UpdateOpHeadsResponse>, Status> {
        self.record_identity(&req);
        Ok(Response::new(UpdateOpHeadsResponse::default()))
    }

    async fn reconcile_op_heads(
        &self,
        req: Request<ReconcileOpHeadsRequest>,
    ) -> Result<Response<ReconcileOpHeadsResponse>, Status> {
        self.record_identity(&req);
        Ok(Response::new(ReconcileOpHeadsResponse::default()))
    }

    async fn publish_operation(
        &self,
        req: Request<PublishOperationRequest>,
    ) -> Result<Response<PublishOperationResponse>, Status> {
        let id = self.record_identity(&req);
        enforce_actor_repo_suffix(
            id.as_ref(),
            self.enforce_repo_suffix,
            &req.get_ref().repo_id,
        )?;
        Ok(Response::new(PublishOperationResponse::default()))
    }
}

#[tonic::async_trait]
impl WorkspaceService for SpyServices {
    async fn get_workspace(
        &self,
        req: Request<GetWorkspaceRequest>,
    ) -> Result<Response<GetWorkspaceResponse>, Status> {
        self.record_identity(&req);
        Ok(Response::new(GetWorkspaceResponse::default()))
    }

    async fn update_workspace(
        &self,
        req: Request<UpdateWorkspaceRequest>,
    ) -> Result<Response<UpdateWorkspaceResponse>, Status> {
        let id = self.record_identity(&req);
        if let Some(ws) = &req.get_ref().workspace {
            enforce_actor_repo_suffix(id.as_ref(), self.enforce_repo_suffix, &ws.repo_id)?;
        }
        Ok(Response::new(UpdateWorkspaceResponse {
            success: true,
            workspace: None,
        }))
    }

    async fn list_workspaces(
        &self,
        req: Request<ListWorkspacesRequest>,
    ) -> Result<Response<ListWorkspacesResponse>, Status> {
        self.record_identity(&req);
        Ok(Response::new(ListWorkspacesResponse::default()))
    }

    async fn check_working_copy_changes(
        &self,
        req: Request<CheckWorkingCopyChangesRequest>,
    ) -> Result<Response<CheckWorkingCopyChangesResponse>, Status> {
        self.record_identity(&req);
        Ok(Response::new(CheckWorkingCopyChangesResponse::default()))
    }

    async fn delete_workspace(
        &self,
        req: Request<DeleteWorkspaceRequest>,
    ) -> Result<Response<DeleteWorkspaceResponse>, Status> {
        let id = self.record_identity(&req);
        enforce_actor_repo_suffix(
            id.as_ref(),
            self.enforce_repo_suffix,
            &req.get_ref().repo_id,
        )?;
        Ok(Response::new(DeleteWorkspaceResponse { existed: false }))
    }
}

struct TestGrpcServer {
    channel: Channel,
    spy: SpyServices,
    _task: tokio::task::JoinHandle<()>,
}

impl TestGrpcServer {
    async fn start(auth_layer: ServerAuthLayer) -> Self {
        let spy = SpyServices::new(auth_layer.enforce_actor_repo_suffix());
        let (mut health_reporter, health_service) = tonic_health::server::health_reporter();
        health_reporter
            .set_service_status("", tonic_health::ServingStatus::Serving)
            .await;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let incoming = TcpListenerStream::new(listener);
        let spy_clone = spy.clone();

        let task = tokio::spawn(async move {
            let _ = Server::builder()
                .http2_max_header_list_size(64 * 1024)
                .layer(auth_layer)
                .add_service(health_service)
                .add_service(BackendServiceServer::new(spy_clone.clone()))
                .add_service(OpStoreServiceServer::new(spy_clone.clone()))
                .add_service(WorkspaceServiceServer::new(spy_clone))
                .serve_with_incoming(incoming)
                .await;
        });

        let channel = Endpoint::from_shared(format!("http://{addr}"))
            .unwrap()
            .connect()
            .await
            .unwrap();
        Self {
            channel,
            spy,
            _task: task,
        }
    }
}

fn with_bearer<T>(msg: T, token: &str) -> Request<T> {
    let mut req = Request::new(msg);
    req.metadata_mut()
        .insert("authorization", format!("Bearer {token}").parse().unwrap());
    req
}

fn sample_commit() -> Commit {
    Commit {
        commit_id: vec![],
        change_id: vec![0x42; 16],
        parent_commit_ids: vec![jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec()],
        root_tree_id: vec![jj_server_common::EMPTY_TREE_ID_BYTES.to_vec()],
        description: "agent change\n".to_string(),
        author: Some(Signature {
            name: "Agent".to_string(),
            email: "agent@example.com".to_string(),
            timestamp: Some(Timestamp {
                millis_since_epoch: 1_750_000_000_000,
                tz_offset: 0,
            }),
        }),
        committer: Some(Signature {
            name: "Agent".to_string(),
            email: "agent@example.com".to_string(),
            timestamp: Some(Timestamp {
                millis_since_epoch: 1_750_000_000_000,
                tz_offset: 0,
            }),
        }),
        predecessors: vec![],
        conflict_labels: vec![],
        secure_sig: None,
        raw_git_commit: vec![],
        external_ids: HashMap::new(),
    }
}

#[tokio::test]
async fn rs256_and_es256_substrate_actor_jwt_injects_caller_identity() {
    let rsa_key = TestSigningKey::generate_rs256("rsa-k1");
    let ec_key = TestSigningKey::generate_es256("ec-k1");
    let oidc = MockOidcServer::start(vec![rsa_key.jwk.clone(), ec_key.jwk.clone()]).await;

    let auth_layer = ServerAuthLayer::new(ServerAuthConfig {
        oidc: Some(OidcAuthConfig::new(&oidc.issuer, "jj-server")),
        ..Default::default()
    })
    .unwrap();
    let srv = TestGrpcServer::start(auth_layer).await;
    let mut client = BackendServiceClient::new(srv.channel.clone());

    let now = now_unix_secs();

    // RS256 Agent Substrate actor JWT.
    let rs256_jwt = rsa_key.sign(&json!({
        "iss": oidc.issuer,
        "aud": "jj-server",
        "sub": "system:actor:oss-demo:coder-1",
        "exp": now + 600,
        "nbf": now - 10,
        "actor.ate.dev": {
            "atespace": "oss-demo",
            "actorName": "coder-1",
            "actorUID": "11111111-2222-3333-4444-555555555555"
        }
    }));
    client
        .read_commit(with_bearer(ReadCommitRequest::default(), &rs256_jwt))
        .await
        .expect("RS256 actor JWT should succeed");
    assert_eq!(
        srv.spy.take_last_identity(),
        Some(CallerIdentity {
            subject: "system:actor:oss-demo:coder-1".to_string(),
            actor_uid: Some("11111111-2222-3333-4444-555555555555".to_string()),
            actor_name: Some("coder-1".to_string()),
            atespace: Some("oss-demo".to_string()),
            is_worker_for_actor: false,
            kind: CallerKind::OidcActor,
        })
    );

    // ES256 Agent Substrate actor JWT.
    let es256_jwt = ec_key.sign(&json!({
        "iss": oidc.issuer,
        "aud": ["other-aud", "jj-server"],
        "sub": "system:actor:oss-demo:reviewer-1",
        "exp": now + 600,
        "actor.ate.dev": {
            "atespace": "oss-demo",
            "actorName": "reviewer-1",
            "actorUID": "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
        }
    }));
    client
        .read_commit(with_bearer(ReadCommitRequest::default(), &es256_jwt))
        .await
        .expect("ES256 actor JWT should succeed");
    assert_eq!(
        srv.spy.take_last_identity(),
        Some(CallerIdentity {
            subject: "system:actor:oss-demo:reviewer-1".to_string(),
            actor_uid: Some("aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee".to_string()),
            actor_name: Some("reviewer-1".to_string()),
            atespace: Some("oss-demo".to_string()),
            is_worker_for_actor: false,
            kind: CallerKind::OidcActor,
        })
    );

    // Standard OIDC user JWT without `actor.ate.dev`.
    let user_jwt = ec_key.sign(&json!({
        "iss": oidc.issuer,
        "aud": "jj-server",
        "sub": "human-dev@example.com",
        "exp": now + 600,
    }));
    client
        .read_commit(with_bearer(ReadCommitRequest::default(), &user_jwt))
        .await
        .expect("OIDC user JWT should succeed");
    assert_eq!(
        srv.spy.take_last_identity(),
        Some(CallerIdentity {
            subject: "human-dev@example.com".to_string(),
            actor_uid: None,
            actor_name: None,
            atespace: None,
            is_worker_for_actor: false,
            kind: CallerKind::OidcUser,
        })
    );
}

#[tokio::test]
async fn invalid_jwts_and_malformed_headers_rejected_with_unauthenticated() {
    let rsa_key = TestSigningKey::generate_rs256("rsa-k1");
    let other_rsa_key = TestSigningKey::generate_rs256("rsa-k1");
    let oidc = MockOidcServer::start(vec![rsa_key.jwk.clone()]).await;

    let auth_layer = ServerAuthLayer::new(ServerAuthConfig {
        oidc: Some(OidcAuthConfig::new(&oidc.issuer, "jj-server")),
        ..Default::default()
    })
    .unwrap();
    let srv = TestGrpcServer::start(auth_layer).await;
    let mut client = BackendServiceClient::new(srv.channel.clone());

    let now = now_unix_secs();

    // Expired (> 60s leeway).
    let expired = rsa_key.sign(&json!({
        "iss": oidc.issuer,
        "aud": "jj-server",
        "sub": "alice",
        "exp": now - 300,
    }));
    // Future nbf (> 60s leeway).
    let future_nbf = rsa_key.sign(&json!({
        "iss": oidc.issuer,
        "aud": "jj-server",
        "sub": "alice",
        "exp": now + 1200,
        "nbf": now + 300,
    }));
    // Wrong aud.
    let wrong_aud = rsa_key.sign(&json!({
        "iss": oidc.issuer,
        "aud": "wrong-audience",
        "sub": "alice",
        "exp": now + 600,
    }));
    // Wrong iss.
    let wrong_iss = rsa_key.sign(&json!({
        "iss": "https://evil.example.com",
        "aud": "jj-server",
        "sub": "alice",
        "exp": now + 600,
    }));
    // Wrong signing key (tampered signature).
    let tampered_sig = other_rsa_key.sign(&json!({
        "iss": oidc.issuer,
        "aud": "jj-server",
        "sub": "alice",
        "exp": now + 600,
    }));
    // Missing sub.
    let missing_sub = rsa_key.sign(&json!({
        "iss": oidc.issuer,
        "aud": "jj-server",
        "exp": now + 600,
    }));
    // Empty sub.
    let empty_sub = rsa_key.sign(&json!({
        "iss": oidc.issuer,
        "aud": "jj-server",
        "sub": "   ",
        "exp": now + 600,
    }));
    // HS256 symmetric algorithm attack.
    let hs256 = jsonwebtoken::encode(
        &Header::new(Algorithm::HS256),
        &json!({
            "iss": oidc.issuer,
            "aud": "jj-server",
            "sub": "alice",
            "exp": now + 600,
        }),
        &EncodingKey::from_secret(b"shared-secret"),
    )
    .unwrap();
    // `alg: none` unsigned token attack.
    let b64 = |val: &Value| {
        base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(serde_json::to_vec(val).unwrap())
    };
    let alg_none = format!(
        "{}.{}.",
        b64(&json!({"alg": "none", "typ": "JWT"})),
        b64(&json!({"iss": oidc.issuer, "aud": "jj-server", "sub": "alice", "exp": now + 600}))
    );
    // Malformed `actor.ate.dev` (non-object) must fail closed rather than downgrade to OidcUser.
    let malformed_actor = rsa_key.sign(&json!({
        "iss": oidc.issuer,
        "aud": "jj-server",
        "sub": "alice",
        "exp": now + 600,
        "actor.ate.dev": "not-an-object",
    }));
    // RFC 7515 `crit` critical JWS header parameters must be rejected (both non-empty and empty).
    let crit_non_empty = rsa_key.sign_with_crit(
        &json!({
            "iss": oidc.issuer,
            "aud": "jj-server",
            "sub": "alice",
            "exp": now + 600,
        }),
        vec!["x-custom-ext".to_string()],
    );
    let crit_empty = rsa_key.sign_with_crit(
        &json!({
            "iss": oidc.issuer,
            "aud": "jj-server",
            "sub": "alice",
            "exp": now + 600,
        }),
        vec![],
    );
    // Oversized > 16 KiB bearer token.
    let oversized = "a".repeat(MAX_AUTH_TOKEN_BYTES + 1);

    for (label, tok) in [
        ("expired", expired),
        ("future_nbf", future_nbf),
        ("wrong_aud", wrong_aud),
        ("wrong_iss", wrong_iss),
        ("tampered_sig", tampered_sig),
        ("missing_sub", missing_sub),
        ("empty_sub", empty_sub),
        ("malformed_actor", malformed_actor),
        ("hs256", hs256),
        ("alg_none", alg_none),
        ("crit_non_empty", crit_non_empty),
        ("crit_empty", crit_empty),
        ("oversized", oversized),
    ] {
        let err = client
            .read_commit(with_bearer(ReadCommitRequest::default(), &tok))
            .await
            .unwrap_err();
        assert_eq!(
            err.code(),
            Code::Unauthenticated,
            "expected UNAUTHENTICATED for {label}, got {err:?}"
        );
    }

    // Duplicate authorization headers and missing header must return UNAUTHENTICATED.
    let missing_err = client
        .read_commit(Request::new(ReadCommitRequest::default()))
        .await
        .unwrap_err();
    assert_eq!(missing_err.code(), Code::Unauthenticated);

    let valid = rsa_key.sign(&json!({
        "iss": oidc.issuer,
        "aud": "jj-server",
        "sub": "alice",
        "exp": now + 600,
    }));
    let mut dup = Request::new(ReadCommitRequest::default());
    dup.metadata_mut()
        .append("authorization", format!("Bearer {valid}").parse().unwrap());
    dup.metadata_mut()
        .append("authorization", format!("Bearer {valid}").parse().unwrap());
    assert_eq!(
        client.read_commit(dup).await.unwrap_err().code(),
        Code::Unauthenticated
    );
}

#[tokio::test]
async fn jwks_key_rotation_refreshes_on_unknown_kid_and_respects_cooldown() {
    let key1 = TestSigningKey::generate_rs256("kid-v1");
    let key2 = TestSigningKey::generate_es256("kid-v2");
    let key3 = TestSigningKey::generate_es256("kid-v3");
    let oidc = MockOidcServer::start(vec![key1.jwk.clone()]).await;

    let validator = OidcValidator::with_cache_timings(
        OidcAuthConfig::new(&oidc.issuer, "jj-server"),
        Duration::from_secs(900),
        Duration::from_secs(60),
    )
    .unwrap();
    let auth_layer =
        ServerAuthLayer::from_validators(BearerAuthInterceptor::default(), Some(validator), None);
    let srv = TestGrpcServer::start(auth_layer).await;
    let mut client = BackendServiceClient::new(srv.channel.clone());

    let now = now_unix_secs();

    // Warm JWKS cache with kid-v1 (1st JWKS fetch).
    let jwt1 = key1.sign(&json!({
        "iss": oidc.issuer,
        "aud": "jj-server",
        "sub": "actor-1",
        "exp": now + 600,
    }));
    client
        .read_commit(with_bearer(ReadCommitRequest::default(), &jwt1))
        .await
        .expect("initial kid-v1 token should succeed");
    assert_eq!(oidc.jwks_fetches(), 1);

    // Rotate IDP to kid-v2; unknown kid triggers a forced refresh (2nd JWKS fetch) and succeeds.
    oidc.set_keys(vec![key1.jwk.clone(), key2.jwk.clone()]);
    let jwt2 = key2.sign(&json!({
        "iss": oidc.issuer,
        "aud": "jj-server",
        "sub": "actor-2",
        "exp": now + 600,
    }));
    client
        .read_commit(with_bearer(ReadCommitRequest::default(), &jwt2))
        .await
        .expect("rotated kid-v2 token should trigger JWKS refresh and succeed");
    assert_eq!(oidc.jwks_fetches(), 2);

    // Subsequent unknown kid within cooldown MUST NOT hammer JWKS endpoint.
    oidc.set_keys(vec![key2.jwk.clone(), key3.jwk.clone()]);
    let jwt3 = key3.sign(&json!({
        "iss": oidc.issuer,
        "aud": "jj-server",
        "sub": "actor-3",
        "exp": now + 600,
    }));
    for _ in 0..3 {
        let err = client
            .read_commit(with_bearer(ReadCommitRequest::default(), &jwt3))
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::Unauthenticated);
    }
    assert_eq!(
        oidc.jwks_fetches(),
        2,
        "unknown-kid requests during cooldown must not refetch JWKS"
    );
}

#[tokio::test]
async fn worker_for_actor_allows_read_only_and_denies_mutating_rpcs() {
    let key = TestSigningKey::generate_es256("ec-worker");
    let oidc = MockOidcServer::start(vec![key.jwk.clone()]).await;

    let auth_layer = ServerAuthLayer::new(ServerAuthConfig {
        oidc: Some(OidcAuthConfig::new(&oidc.issuer, "jj-server")),
        ..Default::default()
    })
    .unwrap();
    let srv = TestGrpcServer::start(auth_layer).await;
    let mut backend = BackendServiceClient::new(srv.channel.clone());
    let mut op_store = OpStoreServiceClient::new(srv.channel.clone());
    let mut workspace = WorkspaceServiceClient::new(srv.channel.clone());

    let now = now_unix_secs();

    // Test truthy / fail-closed encodings of `worker-for-actor`: bool true, non-empty string,
    // non-empty object, empty object `{}` (e.g. Go `*struct{}` presence claims), and empty array.
    for (label, claim_value) in [
        ("bool_true", json!(true)),
        ("non_empty_string", json!("worker-pod-7")),
        ("non_empty_object", json!({"worker": "pod-7"})),
        ("empty_object", json!({})),
        ("empty_array", json!([])),
    ] {
        let jwt = key.sign(&json!({
            "iss": oidc.issuer,
            "aud": "jj-server",
            "sub": "system:actor:ns:agent-w",
            "exp": now + 600,
            "actor.ate.dev": {
                "atespace": "ns",
                "actorName": "agent-w",
                "actorUID": "uid-w"
            },
            "worker-for-actor": claim_value,
        }));

        // Read-only RPCs succeed.
        backend
            .read_commit(with_bearer(ReadCommitRequest::default(), &jwt))
            .await
            .unwrap_or_else(|e| panic!("{label} ReadCommit failed: {e}"));
        assert!(srv.spy.take_last_identity().unwrap().is_worker_for_actor);

        backend
            .list_commits(with_bearer(ListCommitsRequest::default(), &jwt))
            .await
            .unwrap_or_else(|e| panic!("{label} ListCommits failed: {e}"));
        op_store
            .get_op_heads(with_bearer(GetOpHeadsRequest::default(), &jwt))
            .await
            .unwrap_or_else(|e| panic!("{label} GetOpHeads failed: {e}"));
        workspace
            .get_workspace(with_bearer(GetWorkspaceRequest::default(), &jwt))
            .await
            .unwrap_or_else(|e| panic!("{label} GetWorkspace failed: {e}"));
        workspace
            .check_working_copy_changes(with_bearer(
                CheckWorkingCopyChangesRequest::default(),
                &jwt,
            ))
            .await
            .unwrap_or_else(|e| panic!("{label} CheckWorkingCopyChanges failed: {e}"));

        // Mutating RPCs fail with PERMISSION_DENIED before reaching handlers.
        let write_commit_err = backend
            .write_commit(with_bearer(
                WriteCommitRequest {
                    project_id: "proj".to_string(),
                    commit: Some(sample_commit()),
                },
                &jwt,
            ))
            .await
            .unwrap_err();
        assert_eq!(write_commit_err.code(), Code::PermissionDenied, "{label}");

        let reg_repo_err = backend
            .register_repository(with_bearer(RegisterRepositoryRequest::default(), &jwt))
            .await
            .unwrap_err();
        assert_eq!(reg_repo_err.code(), Code::PermissionDenied, "{label}");

        let del_repo_err = backend
            .delete_repository(with_bearer(
                DeleteRepositoryRequest {
                    repo_id: "repo-1".to_string(),
                    project_id: None,
                },
                &jwt,
            ))
            .await
            .unwrap_err();
        assert_eq!(del_repo_err.code(), Code::PermissionDenied, "{label}");

        let pub_op_err = op_store
            .publish_operation(with_bearer(PublishOperationRequest::default(), &jwt))
            .await
            .unwrap_err();
        assert_eq!(pub_op_err.code(), Code::PermissionDenied, "{label}");

        let reconcile_err = op_store
            .reconcile_op_heads(with_bearer(ReconcileOpHeadsRequest::default(), &jwt))
            .await
            .unwrap_err();
        assert_eq!(reconcile_err.code(), Code::PermissionDenied, "{label}");

        let update_ws_err = workspace
            .update_workspace(with_bearer(UpdateWorkspaceRequest::default(), &jwt))
            .await
            .unwrap_err();
        assert_eq!(update_ws_err.code(), Code::PermissionDenied, "{label}");

        let delete_ws_err = workspace
            .delete_workspace(with_bearer(DeleteWorkspaceRequest::default(), &jwt))
            .await
            .unwrap_err();
        assert_eq!(delete_ws_err.code(), Code::PermissionDenied, "{label}");

        // Genuinely unknown / future gRPC methods also fail closed with PERMISSION_DENIED rather
        // than falling through to UNIMPLEMENTED.
        let mut raw_grpc = tonic::client::Grpc::new(srv.channel.clone());
        raw_grpc.ready().await.unwrap();
        let unknown_rpc_path: http::uri::PathAndQuery =
            "/jj_server.backend.BackendService/FutureMutatingRpc"
                .parse()
                .unwrap();
        let unknown_rpc_err = raw_grpc
            .unary::<RegisterRepositoryRequest, RegisterRepositoryResponse, _>(
                with_bearer(RegisterRepositoryRequest::default(), &jwt),
                unknown_rpc_path,
                tonic::codec::ProstCodec::default(),
            )
            .await
            .unwrap_err();
        assert_eq!(
            unknown_rpc_err.code(),
            Code::PermissionDenied,
            "{label} FutureMutatingRpc"
        );
    }

    // Falsy encodings (`false`, `""`, `"   "`, `null`) retain write permissions.
    for claim_value in [json!(false), json!(""), json!("   "), json!(null)] {
        let jwt = key.sign(&json!({
            "iss": oidc.issuer,
            "aud": "jj-server",
            "sub": "system:actor:ns:agent-w",
            "exp": now + 600,
            "worker-for-actor": claim_value,
        }));
        backend
            .register_repository(with_bearer(RegisterRepositoryRequest::default(), &jwt))
            .await
            .expect("falsy worker-for-actor should allow writes");
    }
}

#[tokio::test]
async fn enforce_actor_repo_suffix_policy_over_grpc() {
    let key = TestSigningKey::generate_rs256("rsa-suffix");
    let oidc = MockOidcServer::start(vec![key.jwk.clone()]).await;
    let k8s = MockK8sServer::start(None).await;
    let k8s_tok = make_k8s_sa_jwt("k8s-tok");
    k8s.register_token(
        &k8s_tok,
        "system:serviceaccount:default:bot",
        Some("k8s-uid"),
        Some("jj-server"),
    );

    let mut oidc_cfg = OidcAuthConfig::new(&oidc.issuer, "jj-server");
    oidc_cfg.enforce_actor_repo_suffix = true;

    let auth_layer = ServerAuthLayer::new(ServerAuthConfig {
        static_tokens: BearerAuthInterceptor::try_from_tokens(["static-admin"]).unwrap(),
        oidc: Some(oidc_cfg),
        k8s_tokenreview: Some(K8sTokenReviewConfig::new(&k8s.base_url, "jj-server")),
    })
    .unwrap();
    let srv = TestGrpcServer::start(auth_layer).await;
    let mut backend = BackendServiceClient::new(srv.channel.clone());
    let mut workspace = WorkspaceServiceClient::new(srv.channel.clone());

    let now = now_unix_secs();
    let actor_jwt = key.sign(&json!({
        "iss": oidc.issuer,
        "aud": "jj-server",
        "sub": "system:actor:ns:coder-alpha",
        "exp": now + 600,
        "actor.ate.dev": {
            "atespace": "ns",
            "actorName": "coder-alpha",
            "actorUID": "uid-alpha"
        }
    }));

    // Strictly `<alnum>_<atespace>_<actorName>` is allowed.
    backend
        .register_repository(with_bearer(
            RegisterRepositoryRequest {
                repo_id: Some("deadbeef_ns_coder-alpha".to_string()),
                ..Default::default()
            },
            &actor_jwt,
        ))
        .await
        .expect("expected deadbeef_ns_coder-alpha to succeed");

    // Bare 2-segment repos, hyphen/dot/mixed delimiters, mismatched actorName, missing atespace,
    // wrong atespace, and delimiterless prefixes are rejected with PERMISSION_DENIED.
    for denied_repo in [
        "ns_coder-alpha",
        "ns-coder-alpha",
        "deadbeef-ns-coder-alpha",
        "deadbeef.ns.coder-alpha",
        "deadbeef.ns_coder-alpha",
        "deadbeef_ns-coder-alpha",
        "coder-alpha",
        "deadbeef_coder-alpha",
        "deadbeef_ns_coder-beta",
        "deadbeef_other-ns_coder-alpha",
        "evilns_coder-alpha",
        "shared-main",
    ] {
        let err = workspace
            .update_workspace(with_bearer(
                UpdateWorkspaceRequest {
                    workspace: Some(WorkspaceState {
                        repo_id: denied_repo.to_string(),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
                &actor_jwt,
            ))
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::PermissionDenied, "{denied_repo}");
    }

    // Hyphenated atespace + hyphenated actorName succeeds, while cross-atespace, cross-actor,
    // unscoped, mixed-delimiter, and underscore-in-claim attempts all fail closed.
    let demo_coder_jwt = key.sign(&json!({
        "iss": oidc.issuer,
        "aud": "jj-server",
        "sub": "system:actor:demo:coder-1",
        "exp": now + 600,
        "actor.ate.dev": {
            "atespace": "demo",
            "actorName": "coder-1",
            "actorUID": "uid-demo-coder"
        }
    }));
    let prod_coder_jwt = key.sign(&json!({
        "iss": oidc.issuer,
        "aud": "jj-server",
        "sub": "system:actor:prod-space:coder-1",
        "exp": now + 600,
        "actor.ate.dev": {
            "atespace": "prod-space",
            "actorName": "coder-1",
            "actorUID": "uid-prod-coder"
        }
    }));
    for (tok, repo) in [
        (&demo_coder_jwt, "a1b2c3d4_demo_coder-1"),
        (&prod_coder_jwt, "1234abcd_prod-space_coder-1"),
    ] {
        backend
            .register_repository(with_bearer(
                RegisterRepositoryRequest {
                    repo_id: Some(repo.to_string()),
                    ..Default::default()
                },
                tok,
            ))
            .await
            .unwrap_or_else(|e| panic!("expected {repo} to succeed: {e}"));
    }

    // Victim (demo, coder-1) vs attacker (coder, 1).
    let attacker_coder_1_jwt = key.sign(&json!({
        "iss": oidc.issuer,
        "aud": "jj-server",
        "sub": "system:actor:coder:1",
        "exp": now + 600,
        "actor.ate.dev": {
            "atespace": "coder",
            "actorName": "1",
            "actorUID": "uid-attack-1"
        }
    }));
    // Victim (prod-space, coder-1) vs attacker (space, coder-1).
    let attacker_space_coder_jwt = key.sign(&json!({
        "iss": oidc.issuer,
        "aud": "jj-server",
        "sub": "system:actor:space:coder-1",
        "exp": now + 600,
        "actor.ate.dev": {
            "atespace": "space",
            "actorName": "coder-1",
            "actorUID": "uid-attack-2"
        }
    }));
    // Victim (demo, coder-1) vs attacker (atespace=None, actorName=coder-1).
    let attacker_no_space_jwt = key.sign(&json!({
        "iss": oidc.issuer,
        "aud": "jj-server",
        "sub": "system:actor:coder-1",
        "exp": now + 600,
        "actor.ate.dev": {
            "actorName": "coder-1",
            "actorUID": "uid-attack-3"
        }
    }));
    // Victim (prod, space-coder) vs attacker (prod-space, coder).
    let attacker_prod_space_coder_jwt = key.sign(&json!({
        "iss": oidc.issuer,
        "aud": "jj-server",
        "sub": "system:actor:prod-space:coder",
        "exp": now + 600,
        "actor.ate.dev": {
            "atespace": "prod-space",
            "actorName": "coder",
            "actorUID": "uid-attack-4"
        }
    }));
    // Underscore inside actor claims must also fail closed.
    let underscore_claim_jwt = key.sign(&json!({
        "iss": oidc.issuer,
        "aud": "jj-server",
        "sub": "system:actor:prod_space:coder",
        "exp": now + 600,
        "actor.ate.dev": {
            "atespace": "prod_space",
            "actorName": "coder",
            "actorUID": "uid-underscore"
        }
    }));
    for (label, tok, repo_id) in [
        (
            "attack_1_coder_1_on_underscore",
            &attacker_coder_1_jwt,
            "a1b2c3d4_demo_coder-1",
        ),
        (
            "attack_1_coder_1_on_legacy_hyphen",
            &attacker_coder_1_jwt,
            "demo-coder-1",
        ),
        (
            "attack_2_space_on_prod_space",
            &attacker_space_coder_jwt,
            "1234abcd_prod-space_coder-1",
        ),
        (
            "attack_2_space_on_legacy_hyphen",
            &attacker_space_coder_jwt,
            "prod-space-coder-1",
        ),
        (
            "attack_3_unscoped_on_demo_coder",
            &attacker_no_space_jwt,
            "a1b2c3d4_demo_coder-1",
        ),
        (
            "attack_3_unscoped_on_two_part",
            &attacker_no_space_jwt,
            "a1b2c3d4_coder-1",
        ),
        (
            "attack_4_boundary_shift",
            &attacker_prod_space_coder_jwt,
            "a1b2c3d4_prod_space-coder",
        ),
        (
            "attack_5_mixed_delimiter",
            &demo_coder_jwt,
            "a1b2c3d4.demo_coder-1",
        ),
        (
            "underscore_in_claim",
            &underscore_claim_jwt,
            "a1b2c3d4_prod_space_coder",
        ),
    ] {
        let err = backend
            .delete_repository(with_bearer(
                DeleteRepositoryRequest {
                    repo_id: repo_id.to_string(),
                    project_id: None,
                },
                tok,
            ))
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::PermissionDenied, "{label} on {repo_id}");
    }

    // Non-actor callers (OIDC user, static token, K8s SA) can write to arbitrary repos.
    let user_jwt = key.sign(&json!({
        "iss": oidc.issuer,
        "aud": "jj-server",
        "sub": "human@example.com",
        "exp": now + 600,
    }));
    for caller_token in [user_jwt.as_str(), "static-admin", k8s_tok.as_str()] {
        backend
            .register_repository(with_bearer(
                RegisterRepositoryRequest {
                    repo_id: Some("any-shared-repo".to_string()),
                    ..Default::default()
                },
                caller_token,
            ))
            .await
            .expect("non-actor caller should bypass actor repo suffix restriction");
    }
}

#[tokio::test]
async fn k8s_tokenreview_accepts_caches_rotates_sa_token_and_rejects_invalid() {
    let k8s = MockK8sServer::start(Some("server-sa-v1".to_string())).await;
    let oidc_key = TestSigningKey::generate_rs256("oidc-k1");
    let oidc = MockOidcServer::start(vec![oidc_key.jwk.clone()]).await;

    // A Kubernetes projected ServiceAccount token is itself a 3-part JWT with a different issuer;
    // verify it falls through from OIDC to K8s TokenReview without burning OIDC JWKS.
    let k8s_jwt_like_token = {
        let other = TestSigningKey::generate_rs256("k8s-kid-99");
        other.sign(&json!({
            "iss": "https://kubernetes.default.svc.cluster.local",
            "aud": "jj-server",
            "sub": "system:serviceaccount:jj:runner",
            "exp": now_unix_secs() + 600,
        }))
    };
    k8s.register_token(
        &k8s_jwt_like_token,
        "system:serviceaccount:jj:runner",
        Some("sa-uid-42"),
        Some("jj-server"),
    );

    let sa_file = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(sa_file.path(), "server-sa-v1\n").unwrap();

    let mut k8s_cfg = K8sTokenReviewConfig::new(&k8s.base_url, "jj-server");
    k8s_cfg.sa_token_file = Some(sa_file.path().to_path_buf());

    let k8s_validator =
        K8sTokenReviewValidator::with_cache_ttl(k8s_cfg, Duration::from_secs(30)).unwrap();
    let oidc_validator =
        OidcValidator::new(OidcAuthConfig::new(&oidc.issuer, "jj-server")).unwrap();
    let auth_layer = ServerAuthLayer::from_validators(
        BearerAuthInterceptor::default(),
        Some(oidc_validator),
        Some(k8s_validator),
    );
    let srv = TestGrpcServer::start(auth_layer).await;
    let mut backend = BackendServiceClient::new(srv.channel.clone());

    // First call hits mock K8s TokenReview and populates cache without fetching OIDC JWKS.
    backend
        .read_commit(with_bearer(
            ReadCommitRequest::default(),
            &k8s_jwt_like_token,
        ))
        .await
        .expect("authenticated K8s SA token should succeed");
    assert_eq!(
        oidc.jwks_fetches(),
        0,
        "K8s SA JWT with non-OIDC issuer must not trigger OIDC JWKS fetch"
    );
    assert_eq!(
        oidc.discovery_fetches(),
        0,
        "K8s SA JWT with non-OIDC issuer must not trigger OIDC discovery"
    );
    assert_eq!(k8s.requests(), 1);
    assert_eq!(
        *k8s.state.last_auth_header.lock().unwrap(),
        Some("Bearer server-sa-v1".to_string())
    );
    assert_eq!(
        srv.spy.take_last_identity(),
        Some(CallerIdentity {
            subject: "system:serviceaccount:jj:runner".to_string(),
            actor_uid: Some("sa-uid-42".to_string()),
            actor_name: None,
            atespace: None,
            is_worker_for_actor: false,
            kind: CallerKind::K8sServiceAccount,
        })
    );

    // Second call hits positive SHA-256 cache without calling K8s API again.
    backend
        .read_commit(with_bearer(
            ReadCommitRequest::default(),
            &k8s_jwt_like_token,
        ))
        .await
        .expect("cached K8s SA token should succeed");
    assert_eq!(k8s.requests(), 1);

    // Rotate server's projected SA token file and authenticate a second caller token.
    // The cached `server-sa-v1` token triggers an HTTP 401 from the mock API server, prompting an
    // immediate cache invalidation, reload of `server-sa-v2`, and single retry.
    std::fs::write(sa_file.path(), "server-sa-v2\n").unwrap();
    k8s.set_expected_sa_token(Some("server-sa-v2".to_string()));
    let k8s_sa_token_2 = make_k8s_sa_jwt("k8s-sa-token-2");
    k8s.register_token(
        &k8s_sa_token_2,
        "system:serviceaccount:jj:builder",
        None,
        Some("jj-server"),
    );
    backend
        .read_commit(with_bearer(ReadCommitRequest::default(), &k8s_sa_token_2))
        .await
        .expect("rotated server SA token file should be picked up dynamically");
    assert_eq!(k8s.unauthorized_responses(), 1);
    assert_eq!(k8s.requests(), 3);
    assert_eq!(
        *k8s.state.last_auth_header.lock().unwrap(),
        Some("Bearer server-sa-v2".to_string())
    );

    // Unauthenticated JWT-shaped token is rejected with UNAUTHENTICATED using the newly cached
    // `server-sa-v2` without another HTTP 401 retry.
    let unknown_k8s_jwt = make_k8s_sa_jwt("unknown-k8s-tok");
    let err = backend
        .read_commit(with_bearer(ReadCommitRequest::default(), &unknown_k8s_jwt))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::Unauthenticated);
    assert_eq!(k8s.unauthorized_responses(), 1);
    assert_eq!(k8s.requests(), 4);

    // Non-JWT opaque tokens are pre-filtered locally without calling Kubernetes TokenReview.
    let junk_err = backend
        .read_commit(with_bearer(ReadCommitRequest::default(), "non-jwt-junk"))
        .await
        .unwrap_err();
    assert_eq!(junk_err.code(), Code::Unauthenticated);
    assert_eq!(k8s.requests(), 4);
}

#[tokio::test]
async fn static_bearer_token_and_health_check_coexist_with_oidc_and_k8s() {
    let key = TestSigningKey::generate_rs256("rsa-coexist");
    let oidc = MockOidcServer::start(vec![key.jwk.clone()]).await;
    let k8s = MockK8sServer::start(None).await;

    let auth_layer = ServerAuthLayer::new(ServerAuthConfig {
        static_tokens: BearerAuthInterceptor::try_from_tokens(["dev-static-secret"]).unwrap(),
        oidc: Some(OidcAuthConfig::new(&oidc.issuer, "jj-server")),
        k8s_tokenreview: Some(K8sTokenReviewConfig::new(&k8s.base_url, "jj-server")),
    })
    .unwrap();
    let srv = TestGrpcServer::start(auth_layer).await;

    // Health check stays open with no credentials.
    let mut health = HealthClient::new(srv.channel.clone());
    let health_resp = health
        .check(HealthCheckRequest {
            service: String::new(),
        })
        .await
        .expect("unauthenticated health check should succeed")
        .into_inner();
    assert_eq!(health_resp.status, 1); // SERVING

    // Static token succeeds without any OIDC or K8s HTTP calls.
    let mut backend = BackendServiceClient::new(srv.channel.clone());
    backend
        .read_commit(with_bearer(
            ReadCommitRequest::default(),
            "dev-static-secret",
        ))
        .await
        .expect("static bearer token should succeed");
    assert_eq!(oidc.jwks_fetches(), 0);
    assert_eq!(k8s.requests(), 0);
    assert_eq!(
        srv.spy.take_last_identity().map(|id| id.kind),
        Some(CallerKind::StaticToken)
    );
}

#[tokio::test]
async fn commit_actor_attribution_preserves_git_sha1_and_prevents_spoofing() {
    let key = TestSigningKey::generate_es256("ec-attr");
    let oidc = MockOidcServer::start(vec![key.jwk.clone()]).await;
    let auth_layer = ServerAuthLayer::new(ServerAuthConfig {
        oidc: Some(OidcAuthConfig::new(&oidc.issuer, "jj-server")),
        ..Default::default()
    })
    .unwrap();
    let srv = TestGrpcServer::start(auth_layer).await;
    let mut backend = BackendServiceClient::new(srv.channel.clone());

    let mut expected_commit = sample_commit();
    let expected_sha1 = verify_or_compute_git_commit_hash(&mut expected_commit).unwrap();

    let long_subject = format!("system:actor:atespace-oss:{}", "x".repeat(80));
    assert!(long_subject.len() > 64);

    let actor_jwt = key.sign(&json!({
        "iss": oidc.issuer,
        "aud": "jj-server",
        "sub": long_subject,
        "exp": now_unix_secs() + 600,
        "actor.ate.dev": {
            "atespace": "atespace-oss",
            "actorName": "writer-bot",
            "actorUID": "uid-verified-999"
        }
    }));

    // Client attempts to spoof `actor-sub` and `actor-uid` on WriteCommit.
    let mut spoofed = sample_commit();
    spoofed
        .external_ids
        .insert(ACTOR_SUB_EXTERNAL_ID_KEY.to_string(), b"spoofed".to_vec());
    spoofed
        .external_ids
        .insert(ACTOR_UID_EXTERNAL_ID_KEY.to_string(), b"spoofed".to_vec());

    let resp = backend
        .write_commit(with_bearer(
            WriteCommitRequest {
                project_id: "proj".to_string(),
                commit: Some(spoofed.clone()),
            },
            &actor_jwt,
        ))
        .await
        .expect("WriteCommit with actor attribution should succeed")
        .into_inner();
    assert_eq!(
        resp.commit_id, expected_sha1,
        "Git SHA-1 commit_id must be identical with actor attribution attached"
    );

    // Directly assert the resulting external_ids overwritten by apply_commit_actor_attribution.
    let identity = srv.spy.take_last_identity().unwrap();
    apply_commit_actor_attribution(Some(&identity), &mut spoofed);
    assert_eq!(
        spoofed.external_ids.get(ACTOR_SUB_EXTERNAL_ID_KEY),
        Some(&long_subject.as_bytes().to_vec())
    );
    assert_eq!(
        spoofed.external_ids.get(ACTOR_UID_EXTERNAL_ID_KEY),
        Some(&b"uid-verified-999".to_vec())
    );
    assert_eq!(
        verify_or_compute_git_commit_hash(&mut spoofed).unwrap(),
        expected_sha1
    );
}

#[tokio::test]
async fn real_services_persist_actor_attribution_and_enforce_repo_suffix() {
    use jj_server::backend::JjServerBackendService;
    use jj_server::metrics::{MetricsLayer, ServerMetrics};
    use jj_server::op_store::JjServerOpStoreService;
    use jj_server::store::CompositeStore;
    use jj_server::workspace::JjServerWorkspaceService;

    let key = TestSigningKey::generate_es256("ec-real");
    let oidc = MockOidcServer::start(vec![key.jwk.clone()]).await;

    let mut oidc_cfg = OidcAuthConfig::new(&oidc.issuer, "jj-server");
    oidc_cfg.enforce_actor_repo_suffix = true;
    let auth_layer = ServerAuthLayer::new(ServerAuthConfig {
        oidc: Some(oidc_cfg),
        ..Default::default()
    })
    .unwrap();
    let enforce = auth_layer.enforce_actor_repo_suffix();

    let store = Arc::new(CompositeStore::in_memory());
    let metrics = ServerMetrics::new();
    let backend_svc = JjServerBackendService::with_metrics(store.clone(), metrics.clone())
        .with_actor_repo_suffix_enforcement(enforce);
    let op_store_svc = JjServerOpStoreService::with_metrics(store.clone(), metrics.clone())
        .with_actor_repo_suffix_enforcement(enforce);
    let workspace_svc = JjServerWorkspaceService::with_metrics(store, metrics.clone())
        .with_actor_repo_suffix_enforcement(enforce);

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let incoming = TcpListenerStream::new(listener);
    let _server = tokio::spawn(async move {
        let _ = Server::builder()
            .layer(MetricsLayer::new(metrics))
            .layer(auth_layer)
            .add_service(BackendServiceServer::new(backend_svc))
            .add_service(OpStoreServiceServer::new(op_store_svc))
            .add_service(WorkspaceServiceServer::new(workspace_svc))
            .serve_with_incoming(incoming)
            .await;
    });

    let channel = Endpoint::from_shared(format!("http://{addr}"))
        .unwrap()
        .connect()
        .await
        .unwrap();
    let mut backend = BackendServiceClient::new(channel.clone());
    let mut op_store = OpStoreServiceClient::new(channel.clone());
    let mut workspace = WorkspaceServiceClient::new(channel);

    let now = now_unix_secs();
    let actor_jwt = key.sign(&json!({
        "iss": oidc.issuer,
        "aud": "jj-server",
        "sub": "system:actor:oss-demo:coder-1",
        "exp": now + 600,
        "actor.ate.dev": {
            "atespace": "oss-demo",
            "actorName": "coder-1",
            "actorUID": "actor-uid-777"
        }
    }));

    // Omitting `repo_id` as an OIDC actor under suffix enforcement returns an actionable
    // INVALID_ARGUMENT error instead of synthesizing an unusable UUIDv4 and returning PERMISSION_DENIED.
    let omitted_repo_err = backend
        .register_repository(with_bearer(
            RegisterRepositoryRequest {
                project_id: "demo-proj".to_string(),
                repo_id: None,
                name: None,
                hash_algorithm: 0,
            },
            &actor_jwt,
        ))
        .await
        .unwrap_err();
    assert_eq!(omitted_repo_err.code(), Code::InvalidArgument);
    assert!(
        omitted_repo_err.message().contains("explicit repo_id"),
        "unexpected error message: {}",
        omitted_repo_err.message()
    );

    // Register own repo `<hash>_<atespace>_<actorName>` succeeds; foreign repo, bare 2-segment
    // repo, hyphenated repo, or repo missing `atespace` is rejected.
    backend
        .register_repository(with_bearer(
            RegisterRepositoryRequest {
                project_id: "demo-proj".to_string(),
                repo_id: Some("1234abcd_oss-demo_coder-1".to_string()),
                name: None,
                hash_algorithm: 0,
            },
            &actor_jwt,
        ))
        .await
        .expect("matching repo suffix should succeed");

    for foreign_repo in [
        "1234abcd_oss-demo_coder-2",
        "1234abcd-oss-demo-coder-1",
        "oss-demo_coder-1",
        "1234abcd_coder-1",
        "1234abcd_other-demo_coder-1",
    ] {
        let denied_reg = backend
            .register_repository(with_bearer(
                RegisterRepositoryRequest {
                    project_id: "demo-proj".to_string(),
                    repo_id: Some(foreign_repo.to_string()),
                    name: None,
                    hash_algorithm: 0,
                },
                &actor_jwt,
            ))
            .await
            .unwrap_err();
        assert_eq!(
            denied_reg.code(),
            Code::PermissionDenied,
            "register {foreign_repo}"
        );
    }

    let denied_del = backend
        .delete_repository(with_bearer(
            DeleteRepositoryRequest {
                repo_id: "1234abcd_oss-demo_coder-2".to_string(),
                project_id: None,
            },
            &actor_jwt,
        ))
        .await
        .unwrap_err();
    assert_eq!(denied_del.code(), Code::PermissionDenied);

    let denied_op = op_store
        .write_view(with_bearer(
            WriteViewRequest {
                repo_id: "1234abcd_oss-demo_coder-2".to_string(),
                view: None,
            },
            &actor_jwt,
        ))
        .await
        .unwrap_err();
    assert_eq!(denied_op.code(), Code::PermissionDenied);

    let denied_write_op = op_store
        .write_operation(with_bearer(
            WriteOperationRequest {
                repo_id: "1234abcd_oss-demo_coder-2".to_string(),
                operation: None,
            },
            &actor_jwt,
        ))
        .await
        .unwrap_err();
    assert_eq!(denied_write_op.code(), Code::PermissionDenied);

    let denied_update_heads = op_store
        .update_op_heads(with_bearer(
            UpdateOpHeadsRequest {
                repo_id: "1234abcd_oss-demo_coder-2".to_string(),
                old_op_head_ids: Vec::new(),
                new_op_head_id: vec![0xaa; 16],
            },
            &actor_jwt,
        ))
        .await
        .unwrap_err();
    assert_eq!(denied_update_heads.code(), Code::PermissionDenied);

    let denied_reconcile = op_store
        .reconcile_op_heads(with_bearer(
            ReconcileOpHeadsRequest {
                repo_id: "1234abcd_oss-demo_coder-2".to_string(),
            },
            &actor_jwt,
        ))
        .await
        .unwrap_err();
    assert_eq!(denied_reconcile.code(), Code::PermissionDenied);

    let denied_publish = op_store
        .publish_operation(with_bearer(
            PublishOperationRequest {
                repo_id: "1234abcd_oss-demo_coder-2".to_string(),
                view: None,
                operation: None,
                old_op_head_ids: Vec::new(),
            },
            &actor_jwt,
        ))
        .await
        .unwrap_err();
    assert_eq!(denied_publish.code(), Code::PermissionDenied);

    let denied_update_ws = workspace
        .update_workspace(with_bearer(
            UpdateWorkspaceRequest {
                workspace: Some(WorkspaceState {
                    repo_id: "1234abcd_oss-demo_coder-2".to_string(),
                    user: "alice".to_string(),
                    workspace_name: "default".to_string(),
                    ..Default::default()
                }),
                expected_operation_id: None,
            },
            &actor_jwt,
        ))
        .await
        .unwrap_err();
    assert_eq!(denied_update_ws.code(), Code::PermissionDenied);

    let denied_ws = workspace
        .delete_workspace(with_bearer(
            DeleteWorkspaceRequest {
                repo_id: "1234abcd_oss-demo_coder-2".to_string(),
                workspace_name: "default".to_string(),
            },
            &actor_jwt,
        ))
        .await
        .unwrap_err();
    assert_eq!(denied_ws.code(), Code::PermissionDenied);

    // WriteCommit persists verified actor-sub and actor-uid, strips spoofed values, keeps SHA-1
    // identical, and succeeds even when the client already supplies 16 custom external_ids.
    let mut expected_commit = sample_commit();
    let expected_sha1 = verify_or_compute_git_commit_hash(&mut expected_commit).unwrap();
    let mut commit = sample_commit();
    for idx in 0..16 {
        commit
            .external_ids
            .insert(format!("custom-key-{idx}"), vec![idx as u8]);
    }
    commit
        .external_ids
        .insert(ACTOR_SUB_EXTERNAL_ID_KEY.to_string(), b"spoofed".to_vec());
    commit
        .external_ids
        .insert(ACTOR_UID_EXTERNAL_ID_KEY.to_string(), b"spoofed".to_vec());

    let commit_id = backend
        .write_commit(with_bearer(
            WriteCommitRequest {
                project_id: "demo-proj".to_string(),
                commit: Some(commit),
            },
            &actor_jwt,
        ))
        .await
        .expect("WriteCommit should succeed")
        .into_inner()
        .commit_id;
    assert_eq!(commit_id, expected_sha1);

    let stored = backend
        .read_commit(with_bearer(
            ReadCommitRequest {
                project_id: "demo-proj".to_string(),
                commit_id,
            },
            &actor_jwt,
        ))
        .await
        .expect("ReadCommit should succeed")
        .into_inner()
        .commit
        .expect("commit present");
    assert_eq!(
        stored.external_ids.get(ACTOR_SUB_EXTERNAL_ID_KEY),
        Some(&b"system:actor:oss-demo:coder-1".to_vec())
    );
    assert_eq!(
        stored.external_ids.get(ACTOR_UID_EXTERNAL_ID_KEY),
        Some(&b"actor-uid-777".to_vec())
    );

    let deleted = backend
        .delete_repository(with_bearer(
            DeleteRepositoryRequest {
                repo_id: "1234abcd_oss-demo_coder-1".to_string(),
                project_id: Some("demo-proj".to_string()),
            },
            &actor_jwt,
        ))
        .await
        .expect("deleting own repo should succeed")
        .into_inner();
    assert!(deleted.existed);
}

#[tokio::test]
async fn jwk_key_ops_excluding_verify_is_rejected() {
    let mut key = TestSigningKey::generate_es256("ec-encrypt-only");
    key.jwk.common.key_operations = Some(vec![jsonwebtoken::jwk::KeyOperations::Encrypt]);
    let oidc = MockOidcServer::start(vec![key.jwk.clone()]).await;
    let validator = OidcValidator::new(OidcAuthConfig::new(&oidc.issuer, "jj-server")).unwrap();
    let jwt = key.sign(&json!({
        "iss": oidc.issuer,
        "aud": "jj-server",
        "sub": "alice",
        "exp": now_unix_secs() + 600,
    }));
    assert!(
        validator.verify(&jwt).await.is_err(),
        "JWK whose key_ops excludes Verify must not verify JWTs"
    );
}

#[tokio::test]
async fn oidc_issuer_failure_does_not_fall_through_to_k8s_tokenreview() {
    let key = TestSigningKey::generate_es256("ec-authoritative");
    let oidc = MockOidcServer::start(vec![key.jwk.clone()]).await;
    let k8s = MockK8sServer::start(None).await;

    let now = now_unix_secs();
    // Register tokens claiming the configured OIDC issuer in MockK8sServer to simulate an API
    // server that also trusts the same JWTs without enforcing Substrate actor policy.
    let expired_actor_jwt = key.sign(&json!({
        "iss": oidc.issuer,
        "aud": "jj-server",
        "sub": "system:actor:oss-demo:coder-1",
        "exp": now - 300,
        "worker-for-actor": true,
    }));
    let malformed_actor_jwt = key.sign(&json!({
        "iss": oidc.issuer,
        "aud": "jj-server",
        "sub": "system:actor:oss-demo:coder-1",
        "exp": now + 600,
        "actor.ate.dev": "not-an-object",
    }));
    let b64 = |val: &Value| {
        base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(serde_json::to_vec(val).unwrap())
    };
    let payload_b64 = b64(&json!({
        "iss": oidc.issuer,
        "aud": "jj-server",
        "sub": "system:actor:oss-demo:coder-1",
        "exp": now + 600,
        "worker-for-actor": true,
    }));
    let es512_jwt = format!(
        "{}.{}.fakesig",
        b64(&json!({"alg": "ES512", "typ": "JWT"})),
        payload_b64
    );
    let alg_none_with_sig_jwt = format!(
        "{}.{}.dummysig",
        b64(&json!({"alg": "none", "typ": "JWT"})),
        payload_b64
    );
    let alg_none_empty_sig_jwt = format!(
        "{}.{}.",
        b64(&json!({"alg": "none", "typ": "JWT"})),
        payload_b64
    );
    let mut padded_sub = String::from("system:actor:oss-demo:coder-1");
    let padded_payload_b64 = loop {
        let encoded = base64::engine::general_purpose::URL_SAFE.encode(
            serde_json::to_vec(&json!({
                "iss": oidc.issuer,
                "aud": "jj-server",
                "sub": padded_sub,
                "exp": now + 600,
                "worker-for-actor": true,
            }))
            .unwrap(),
        );
        if encoded.ends_with('=') {
            break encoded;
        }
        padded_sub.push('x');
    };
    let padded_payload_jwt = format!(
        "{}.{}.dummysig",
        b64(&json!({"alg": "RS256", "typ": "JWT"})),
        padded_payload_b64
    );
    let crit_header_jwt = key.sign_with_crit(
        &json!({
            "iss": oidc.issuer,
            "aud": "jj-server",
            "sub": "system:actor:oss-demo:coder-1",
            "exp": now + 600,
            "worker-for-actor": true,
        }),
        vec!["x-unsupported-crit".to_string()],
    );
    let trailing_slash_iss_jwt = key.sign(&json!({
        "iss": format!("{}/", oidc.issuer),
        "aud": "jj-server",
        "sub": "system:actor:oss-demo:coder-1",
        "exp": now + 600,
        "worker-for-actor": true,
    }));
    let upper_scheme_iss_jwt = key.sign(&json!({
        "iss": oidc.issuer.replacen("http://", "HTTP://", 1),
        "aud": "jj-server",
        "sub": "system:actor:oss-demo:coder-1",
        "exp": now + 600,
        "worker-for-actor": true,
    }));
    for tok in [
        &expired_actor_jwt,
        &malformed_actor_jwt,
        &es512_jwt,
        &alg_none_with_sig_jwt,
        &alg_none_empty_sig_jwt,
        &padded_payload_jwt,
        &crit_header_jwt,
        &trailing_slash_iss_jwt,
        &upper_scheme_iss_jwt,
    ] {
        k8s.register_token(
            tok,
            "system:actor:oss-demo:coder-1",
            Some("uid-1"),
            Some("jj-server"),
        );
    }

    let auth_layer = ServerAuthLayer::new(ServerAuthConfig {
        oidc: Some(OidcAuthConfig::new(&oidc.issuer, "jj-server")),
        k8s_tokenreview: Some(K8sTokenReviewConfig::new(&k8s.base_url, "jj-server")),
        ..Default::default()
    })
    .unwrap();
    let srv = TestGrpcServer::start(auth_layer).await;
    let mut backend = BackendServiceClient::new(srv.channel.clone());

    for (label, tok) in [
        ("expired_actor_jwt", &expired_actor_jwt),
        ("malformed_actor_jwt", &malformed_actor_jwt),
        ("es512_jwt", &es512_jwt),
        ("alg_none_with_sig_jwt", &alg_none_with_sig_jwt),
        ("alg_none_empty_sig_jwt", &alg_none_empty_sig_jwt),
        ("padded_payload_jwt", &padded_payload_jwt),
        ("crit_header_jwt", &crit_header_jwt),
        ("trailing_slash_iss_jwt", &trailing_slash_iss_jwt),
        ("upper_scheme_iss_jwt", &upper_scheme_iss_jwt),
    ] {
        let err = backend
            .write_commit(with_bearer(
                WriteCommitRequest {
                    project_id: "proj".to_string(),
                    commit: Some(sample_commit()),
                },
                tok,
            ))
            .await
            .unwrap_err();
        assert_eq!(
            err.code(),
            Code::Unauthenticated,
            "{label} must fail closed with UNAUTHENTICATED"
        );
    }
    assert_eq!(
        k8s.requests(),
        0,
        "rejected JWTs claiming the configured OIDC issuer must never fall through to TokenReview"
    );
}

#[tokio::test]
async fn oidc_ttl_expiry_rediscovers_rotated_jwks_uri() {
    let key1 = TestSigningKey::generate_es256("ec-uri-v1");
    let key2 = TestSigningKey::generate_es256("ec-uri-v2");
    let oidc = MockOidcServer::start(vec![key1.jwk.clone()]).await;

    let validator = OidcValidator::with_cache_timings(
        OidcAuthConfig::new(&oidc.issuer, "jj-server"),
        Duration::from_millis(40),
        Duration::from_secs(60),
    )
    .unwrap();
    let now = now_unix_secs();

    let jwt1 = key1.sign(&json!({
        "iss": oidc.issuer,
        "aud": "jj-server",
        "sub": "actor-v1",
        "exp": now + 600,
    }));
    assert_eq!(validator.verify(&jwt1).await.unwrap().subject, "actor-v1");
    assert_eq!(oidc.discovery_fetches(), 1);
    assert_eq!(oidc.jwks_fetches(), 1);

    // Rotate discovery's `jwks_uri` to `/jwks-v2.json` (retiring `/jwks.json` to HTTP 404)
    // and wait for `jwks_ttl` to expire.
    oidc.rotate_jwks_path("/jwks-v2.json", vec![key2.jwk.clone()]);
    tokio::time::sleep(Duration::from_millis(60)).await;

    let jwt2 = key2.sign(&json!({
        "iss": oidc.issuer,
        "aud": "jj-server",
        "sub": "actor-v2",
        "exp": now + 600,
    }));
    assert_eq!(validator.verify(&jwt2).await.unwrap().subject, "actor-v2");
    assert_eq!(
        oidc.discovery_fetches(),
        2,
        "TTL expiry must re-run OIDC discovery to pick up rotated jwks_uri"
    );
    assert_eq!(oidc.jwks_fetches(), 2);
}

#[tokio::test]
async fn kidless_expired_jwt_does_not_trigger_forced_jwks_refresh() {
    let key = TestSigningKey::generate_es256("ec-kidless");
    let oidc = MockOidcServer::start(vec![key.jwk.clone()]).await;
    let validator = OidcValidator::with_cache_timings(
        OidcAuthConfig::new(&oidc.issuer, "jj-server"),
        Duration::from_secs(900),
        Duration::from_secs(60),
    )
    .unwrap();
    let now = now_unix_secs();

    // Warm JWKS cache.
    let valid_jwt = key.sign_without_kid(&json!({
        "iss": oidc.issuer,
        "aud": "jj-server",
        "sub": "alice",
        "exp": now + 600,
    }));
    assert_eq!(validator.verify(&valid_jwt).await.unwrap().subject, "alice");
    assert_eq!(oidc.jwks_fetches(), 1);

    // An expired kid-less JWT signed by the valid cached key must NOT burn a forced JWKS refresh.
    let expired_kidless = key.sign_without_kid(&json!({
        "iss": oidc.issuer,
        "aud": "jj-server",
        "sub": "alice",
        "exp": now - 300,
    }));
    assert!(validator.verify(&expired_kidless).await.is_err());
    assert_eq!(
        oidc.jwks_fetches(),
        1,
        "expired kid-less JWT must not trigger forced JWKS refresh"
    );
}

#[tokio::test]
async fn concurrent_kidless_key_rotation_succeeds_for_all_waiters_with_single_refresh() {
    let key1 = TestSigningKey::generate_es256("ec-rot-v1");
    let key2 = TestSigningKey::generate_es256("ec-rot-v2");
    let oidc = MockOidcServer::start(vec![key1.jwk.clone()]).await;

    let validator = OidcValidator::with_cache_timings(
        OidcAuthConfig::new(&oidc.issuer, "jj-server"),
        Duration::from_secs(900),
        Duration::from_secs(60),
    )
    .unwrap();
    let now = now_unix_secs();

    // Warm JWKS cache with key1.
    let warmup_jwt = key1.sign_without_kid(&json!({
        "iss": oidc.issuer,
        "aud": "jj-server",
        "sub": "warmup-actor",
        "exp": now + 600,
    }));
    assert_eq!(
        validator.verify(&warmup_jwt).await.unwrap().subject,
        "warmup-actor"
    );
    assert_eq!(oidc.jwks_fetches(), 1);

    // Rotate IDP to key2 and hold the JWKS response briefly so the second concurrent kid-less
    // request deterministically reads the stale cache and queues behind `refresh_lock`.
    oidc.set_keys(vec![key2.jwk.clone()]);
    oidc.set_jwks_delay(Duration::from_millis(60));

    let jwt_a = key2.sign_without_kid(&json!({
        "iss": oidc.issuer,
        "aud": "jj-server",
        "sub": "concurrent-a",
        "exp": now + 600,
    }));
    let jwt_b = key2.sign_without_kid(&json!({
        "iss": oidc.issuer,
        "aud": "jj-server",
        "sub": "concurrent-b",
        "exp": now + 600,
    }));

    let (res_a, res_b) = tokio::join!(validator.verify(&jwt_a), validator.verify(&jwt_b));
    assert_eq!(
        res_a
            .expect("first concurrent kid-less rotation request should succeed")
            .subject,
        "concurrent-a"
    );
    assert_eq!(
        res_b.expect("second concurrent kid-less rotation request must reuse refreshed JWKS instead of hitting cooldown").subject,
        "concurrent-b"
    );
    assert_eq!(
        oidc.jwks_fetches(),
        2,
        "concurrent kid-less rotation must perform exactly 1 refresh fetch"
    );
}

#[tokio::test]
async fn cold_cache_and_ttl_expiry_unknown_key_do_not_double_fetch_or_burn_cooldown() {
    let key1 = TestSigningKey::generate_es256("ec-k1");
    let key2 = TestSigningKey::generate_es256("ec-k2");
    let key3 = TestSigningKey::generate_es256("ec-k3");
    let oidc = MockOidcServer::start(vec![key1.jwk.clone()]).await;

    let validator = OidcValidator::with_cache_timings(
        OidcAuthConfig::new(&oidc.issuer, "jj-server"),
        Duration::from_secs(900),
        Duration::from_secs(60),
    )
    .unwrap();
    let now = now_unix_secs();

    // Cold cache with an unknown `kid` must perform only 1 JWKS fetch (no immediate second
    // fetch via `refresh_jwks_on_miss`) and must NOT burn `last_forced_refresh` cooldown.
    let unknown_kid_jwt = key2.sign(&json!({
        "iss": oidc.issuer,
        "aud": "jj-server",
        "sub": "actor-k2",
        "exp": now + 600,
    }));
    assert!(validator.verify(&unknown_kid_jwt).await.is_err());
    assert_eq!(
        oidc.jwks_fetches(),
        1,
        "cold-cache unknown kid must not double-fetch JWKS"
    );
    assert_eq!(
        oidc.discovery_fetches(),
        1,
        "cold-cache unknown kid must not double-fetch OIDC discovery"
    );

    // Immediately rotating IDP to include `key2` within the warm TTL window must still trigger a
    // forced refresh (proving the cold-cache miss did not burn cooldown).
    oidc.set_keys(vec![key1.jwk.clone(), key2.jwk.clone()]);
    assert_eq!(
        validator
            .verify(&unknown_kid_jwt)
            .await
            .expect("real rotation right after cold-cache miss must still refresh")
            .subject,
        "actor-k2"
    );
    assert_eq!(oidc.jwks_fetches(), 2);

    // TTL-expired request with an invalid kid-less signature must also perform only 1 JWKS
    // fetch and leave forced-refresh cooldown untouched on a fresh validator instance.
    let oidc_ttl = MockOidcServer::start(vec![key1.jwk.clone()]).await;
    let ttl_validator = OidcValidator::with_cache_timings(
        OidcAuthConfig::new(&oidc_ttl.issuer, "jj-server"),
        Duration::from_millis(120),
        Duration::from_secs(60),
    )
    .unwrap();
    let warm_jwt = key1.sign_without_kid(&json!({
        "iss": oidc_ttl.issuer,
        "aud": "jj-server",
        "sub": "actor-k1",
        "exp": now + 600,
    }));
    assert_eq!(
        ttl_validator.verify(&warm_jwt).await.unwrap().subject,
        "actor-k1"
    );
    assert_eq!(oidc_ttl.jwks_fetches(), 1);

    // Wait for `jwks_ttl` to expire, then send an invalid kid-less token signed by `key3`.
    tokio::time::sleep(Duration::from_millis(160)).await;
    let invalid_kidless_jwt = key3.sign_without_kid(&json!({
        "iss": oidc_ttl.issuer,
        "aud": "jj-server",
        "sub": "actor-k3",
        "exp": now + 600,
    }));
    assert!(ttl_validator.verify(&invalid_kidless_jwt).await.is_err());
    assert_eq!(
        oidc_ttl.jwks_fetches(),
        2,
        "TTL-expired invalid kid-less JWT must perform only 1 fetch"
    );

    // Immediately rotate IDP to include `key3` and verify a real rotation still refreshes without
    // being blocked by a burned cooldown.
    oidc_ttl.set_keys(vec![key1.jwk.clone(), key3.jwk.clone()]);
    assert_eq!(
        ttl_validator
            .verify(&invalid_kidless_jwt)
            .await
            .expect("real rotation right after TTL-expired miss must still refresh")
            .subject,
        "actor-k3"
    );
    assert_eq!(oidc_ttl.jwks_fetches(), 3);
}

#[tokio::test]
async fn jwks_cold_cache_and_ttl_expiry_outage_backs_off_within_cooldown_and_recovers() {
    let key = TestSigningKey::generate_es256("ec-outage");
    let oidc = MockOidcServer::start(vec![key.jwk.clone()]).await;
    oidc.set_outage(true);
    oidc.set_jwks_delay(Duration::from_millis(40));

    let validator = OidcValidator::with_cache_timings(
        OidcAuthConfig::new(&oidc.issuer, "jj-server"),
        Duration::from_millis(80),
        Duration::from_millis(120),
    )
    .unwrap()
    .with_jwks_max_stale_age(Duration::from_millis(280));
    let now = now_unix_secs();
    let jwt = key.sign(&json!({
        "iss": oidc.issuer,
        "aud": "jj-server",
        "sub": "outage-actor",
        "exp": now + 600,
    }));

    // Cold-cache outage: concurrent waiters behind `refresh_lock` AND subsequent sequential
    // callers within `refresh_cooldown` must fast-fail without issuing additional IDP fetches.
    let (res_a, res_b) = tokio::join!(validator.verify(&jwt), validator.verify(&jwt));
    assert!(res_a.is_err());
    assert!(res_b.is_err());
    for _ in 0..3 {
        assert!(validator.verify(&jwt).await.is_err());
    }
    assert_eq!(
        oidc.discovery_fetches(),
        1,
        "cold-cache IDP outage must back off within refresh_cooldown"
    );
    assert_eq!(oidc.jwks_fetches(), 0);

    // Recover IDP and wait past `refresh_cooldown`; next request loads JWKS and succeeds.
    oidc.set_outage(false);
    oidc.set_jwks_delay(Duration::ZERO);
    tokio::time::sleep(Duration::from_millis(140)).await;
    assert_eq!(
        validator
            .verify(&jwt)
            .await
            .expect("OIDC verification should recover after outage backoff expires")
            .subject,
        "outage-actor"
    );
    assert_eq!(oidc.discovery_fetches(), 2);
    assert_eq!(oidc.jwks_fetches(), 1);

    // TTL-expired cache outage within `jwks_max_stale_age`: wait for `jwks_ttl` to expire,
    // trigger outage again, and verify stale keys keep serving callers while only 1 retry hits
    // the IDP within `refresh_cooldown`.
    tokio::time::sleep(Duration::from_millis(100)).await;
    oidc.set_outage(true);
    oidc.set_jwks_delay(Duration::from_millis(40));

    let (res_c, res_d) = tokio::join!(validator.verify(&jwt), validator.verify(&jwt));
    assert_eq!(
        res_c.expect("stale fallback within max stale age").subject,
        "outage-actor"
    );
    assert_eq!(
        res_d.expect("stale fallback during cooldown").subject,
        "outage-actor"
    );
    for _ in 0..3 {
        assert_eq!(
            validator
                .verify(&jwt)
                .await
                .expect("cooldown call within max stale age")
                .subject,
            "outage-actor"
        );
    }
    assert_eq!(
        oidc.discovery_fetches(),
        3,
        "TTL-expired IDP outage must back off within refresh_cooldown"
    );

    // Once `jwks_max_stale_age` (280ms from initial fetch) elapses while IDP is still down,
    // verification fails closed and still respects `refresh_cooldown`.
    tokio::time::sleep(Duration::from_millis(220)).await;
    assert!(validator.verify(&jwt).await.is_err());
    assert_eq!(oidc.discovery_fetches(), 4);

    oidc.set_outage(false);
    oidc.set_jwks_delay(Duration::ZERO);
    tokio::time::sleep(Duration::from_millis(140)).await;
    assert_eq!(
        validator
            .verify(&jwt)
            .await
            .expect("OIDC verification should recover after TTL-expired outage backoff")
            .subject,
        "outage-actor"
    );
    assert_eq!(oidc.discovery_fetches(), 5);
    assert_eq!(oidc.jwks_fetches(), 2);
}

#[tokio::test]
async fn oidc_explicit_jwks_uri_bypasses_discovery() {
    let key = TestSigningKey::generate_es256("ec-explicit-uri");
    let oidc = MockOidcServer::start(vec![]).await;
    oidc.rotate_jwks_path("/jwks-v2.json", vec![key.jwk.clone()]);

    let mut cfg = OidcAuthConfig::new(&oidc.issuer, "jj-server");
    cfg.jwks_uri = Some(format!("{}/jwks-v2.json", oidc.issuer));
    let validator = OidcValidator::new(cfg).unwrap();

    let jwt = key.sign(&json!({
        "iss": oidc.issuer,
        "aud": "jj-server",
        "sub": "explicit-jwks-actor",
        "exp": now_unix_secs() + 600,
    }));
    let identity = validator
        .verify(&jwt)
        .await
        .expect("explicit jwks_uri should verify JWT without discovery");
    assert_eq!(identity.subject, "explicit-jwks-actor");
    assert_eq!(
        oidc.discovery_fetches(),
        0,
        "explicit jwks_uri must bypass /.well-known/openid-configuration"
    );
    assert_eq!(oidc.jwks_fetches(), 1);
}

#[tokio::test]
async fn k8s_tokenreview_ttl_expiry_singleflight_and_cancellation_safety() {
    let k8s = MockK8sServer::start(None).await;
    let ttl_token = make_k8s_sa_jwt("ttl-token");
    let burst_token = make_k8s_sa_jwt("burst-token");
    let cancel_token = make_k8s_sa_jwt("cancel-token");
    k8s.register_token(
        &ttl_token,
        "system:serviceaccount:jj:ttl-sa",
        Some("ttl-uid"),
        Some("jj-server"),
    );

    let cfg = K8sTokenReviewConfig::new(&k8s.base_url, "jj-server");
    let validator =
        Arc::new(K8sTokenReviewValidator::with_cache_ttl(cfg, Duration::from_millis(80)).unwrap());

    // Positive cache serves hits within TTL even after revocation, then re-verifies and rejects
    // once TTL expires.
    let first = validator
        .verify(&ttl_token)
        .await
        .expect("initial K8s TokenReview should succeed");
    assert_eq!(first.subject, "system:serviceaccount:jj:ttl-sa");
    assert_eq!(k8s.requests(), 1);

    k8s.revoke_token(&ttl_token);
    assert_eq!(
        validator
            .verify(&ttl_token)
            .await
            .expect("cached hit within TTL should succeed")
            .subject,
        "system:serviceaccount:jj:ttl-sa"
    );
    assert_eq!(k8s.requests(), 1);

    tokio::time::sleep(Duration::from_millis(120)).await;
    assert!(
        validator.verify(&ttl_token).await.is_err(),
        "revoked token must be rejected after cache TTL expiry"
    );
    assert_eq!(k8s.requests(), 2);

    // Concurrent cache misses for the same token digest coalesce into a single TokenReview POST.
    k8s.register_token(
        &burst_token,
        "system:serviceaccount:jj:burst-sa",
        Some("burst-uid"),
        Some("jj-server"),
    );
    k8s.set_delay(Duration::from_millis(80));

    let results = futures::future::join_all((0..8).map(|_| {
        let v = Arc::clone(&validator);
        let tok = burst_token.clone();
        async move { v.verify(&tok).await }
    }))
    .await;
    for res in results {
        let id = res.expect("coalesced TokenReview caller should succeed");
        assert_eq!(id.subject, "system:serviceaccount:jj:burst-sa");
        assert_eq!(id.actor_uid.as_deref(), Some("burst-uid"));
    }
    assert_eq!(
        k8s.requests(),
        3,
        "8 concurrent misses for the same token must fire exactly 1 TokenReview POST"
    );

    // Cancelling the singleflight leader wakes coalesced waiters so a waiter promotes
    // to leader instead of hanging.
    k8s.register_token(
        &cancel_token,
        "system:serviceaccount:jj:cancel-sa",
        Some("cancel-uid"),
        Some("jj-server"),
    );
    k8s.set_delay(Duration::from_millis(200));

    let leader = tokio::spawn({
        let v = Arc::clone(&validator);
        let tok = cancel_token.clone();
        async move { v.verify(&tok).await }
    });
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while k8s.requests() < 4 {
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for singleflight leader to reach mock K8s server"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    let waiter = tokio::spawn({
        let v = Arc::clone(&validator);
        let tok = cancel_token.clone();
        async move { v.verify(&tok).await }
    });
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert_eq!(
        k8s.requests(),
        4,
        "waiter must coalesce onto active leader flight instead of firing a duplicate POST"
    );

    k8s.set_delay(Duration::ZERO);
    leader.abort();
    let _ = leader.await;

    let promoted = tokio::time::timeout(Duration::from_secs(5), waiter)
        .await
        .expect("waiter must not hang when singleflight leader is cancelled")
        .expect("waiter task should not panic")
        .expect("waiter should promote to leader and succeed");
    assert_eq!(promoted.subject, "system:serviceaccount:jj:cancel-sa");
    assert_eq!(k8s.requests(), 5);

    // Extreme cache TTL (`Duration::MAX`) must not panic on `Instant` addition overflow.
    let max_ttl_cfg = K8sTokenReviewConfig::new(&k8s.base_url, "jj-server");
    let max_ttl_validator =
        K8sTokenReviewValidator::with_cache_ttl(max_ttl_cfg, Duration::MAX).unwrap();
    let max_ttl_id = max_ttl_validator
        .verify(&burst_token)
        .await
        .expect("Duration::MAX cache TTL must not overflow-panic");
    assert_eq!(max_ttl_id.subject, "system:serviceaccount:jj:burst-sa");
}

#[tokio::test]
async fn real_services_write_commit_attribution_matrix_and_first_writer_preservation() {
    use jj_server::backend::JjServerBackendService;
    use jj_server::metrics::{MetricsLayer, ServerMetrics};
    use jj_server::store::CompositeStore;

    let key = TestSigningKey::generate_es256("ec-matrix");
    let oidc = MockOidcServer::start(vec![key.jwk.clone()]).await;
    let k8s = MockK8sServer::start(None).await;
    let k8s_with_uid = make_k8s_sa_jwt("k8s-with-uid");
    let k8s_no_uid = make_k8s_sa_jwt("k8s-no-uid");
    k8s.register_token(
        &k8s_with_uid,
        "system:serviceaccount:ci:runner",
        Some("k8s-uid-55"),
        Some("jj-server"),
    );
    k8s.register_token(
        &k8s_no_uid,
        "system:serviceaccount:ci:minimal",
        None,
        Some("jj-server"),
    );

    let mut oidc_cfg = OidcAuthConfig::new(&oidc.issuer, "jj-server");
    oidc_cfg.enforce_actor_repo_suffix = true;
    let auth_layer = ServerAuthLayer::new(ServerAuthConfig {
        static_tokens: BearerAuthInterceptor::try_from_tokens(["static-matrix-secret"]).unwrap(),
        oidc: Some(oidc_cfg),
        k8s_tokenreview: Some(K8sTokenReviewConfig::new(&k8s.base_url, "jj-server")),
    })
    .unwrap();
    let enforce = auth_layer.enforce_actor_repo_suffix();

    let store = Arc::new(CompositeStore::in_memory());
    let metrics = ServerMetrics::new();
    let backend_svc = JjServerBackendService::with_metrics(store, metrics.clone())
        .with_actor_repo_suffix_enforcement(enforce);

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let incoming = TcpListenerStream::new(listener);
    let _server = tokio::spawn(async move {
        let _ = Server::builder()
            .layer(MetricsLayer::new(metrics))
            .layer(auth_layer)
            .add_service(BackendServiceServer::new(backend_svc))
            .serve_with_incoming(incoming)
            .await;
    });

    let channel = Endpoint::from_shared(format!("http://{addr}"))
        .unwrap()
        .connect()
        .await
        .unwrap();
    let mut backend = BackendServiceClient::new(channel);

    let now = now_unix_secs();
    let actor_jwt = key.sign(&json!({
        "iss": oidc.issuer,
        "aud": "jj-server",
        "sub": "system:actor:ns:writer-a",
        "exp": now + 600,
        "actor.ate.dev": {
            "atespace": "ns",
            "actorName": "writer-a",
            "actorUID": "uid-writer-a"
        }
    }));
    let user_jwt = key.sign(&json!({
        "iss": oidc.issuer,
        "aud": "jj-server",
        "sub": "human@example.com",
        "exp": now + 600,
    }));

    backend
        .register_project(with_bearer(
            RegisterProjectRequest {
                project_id: Some("attr-proj".to_string()),
                name: None,
            },
            "static-matrix-secret",
        ))
        .await
        .expect("register project should succeed");

    // Non-actor callers can still omit `repo_id` even when actor suffix enforcement is enabled.
    for (label, tok) in [
        ("oidc_user", user_jwt.as_str()),
        ("k8s_sa", k8s_with_uid.as_str()),
        ("static_token", "static-matrix-secret"),
    ] {
        let resp = backend
            .register_repository(with_bearer(
                RegisterRepositoryRequest {
                    project_id: "attr-proj".to_string(),
                    repo_id: None,
                    name: None,
                    hash_algorithm: 0,
                },
                tok,
            ))
            .await
            .unwrap_or_else(|e| panic!("{label} RegisterRepository(None) failed: {e}"))
            .into_inner();
        assert!(!resp.repo_id.is_empty(), "{label} should allocate repo_id");
    }

    let make_spoofed_commit = |desc: &str| {
        let mut commit = sample_commit();
        commit.description = format!("{desc}\n");
        commit
            .external_ids
            .insert(ACTOR_SUB_EXTERNAL_ID_KEY.to_string(), b"spoof-sub".to_vec());
        commit
            .external_ids
            .insert(ACTOR_UID_EXTERNAL_ID_KEY.to_string(), b"spoof-uid".to_vec());
        commit
    };

    // OidcActor stamps verified actor-sub + actor-uid, and a repeat WriteCommit of the same
    // commit by a second caller preserves the first writer's attribution.
    let commit_a = make_spoofed_commit("commit-a-first-writer");
    let commit_a_id = backend
        .write_commit(with_bearer(
            WriteCommitRequest {
                project_id: "attr-proj".to_string(),
                commit: Some(commit_a.clone()),
            },
            &actor_jwt,
        ))
        .await
        .expect("OidcActor WriteCommit should succeed")
        .into_inner()
        .commit_id;
    let repeat_id = backend
        .write_commit(with_bearer(
            WriteCommitRequest {
                project_id: "attr-proj".to_string(),
                commit: Some(commit_a),
            },
            &k8s_with_uid,
        ))
        .await
        .expect("idempotent repeat WriteCommit by second caller should succeed")
        .into_inner()
        .commit_id;
    assert_eq!(repeat_id, commit_a_id);
    let stored_a = backend
        .read_commit(with_bearer(
            ReadCommitRequest {
                project_id: "attr-proj".to_string(),
                commit_id: commit_a_id,
            },
            "static-matrix-secret",
        ))
        .await
        .unwrap()
        .into_inner()
        .commit
        .unwrap();
    assert_eq!(
        stored_a.external_ids.get(ACTOR_SUB_EXTERNAL_ID_KEY),
        Some(&b"system:actor:ns:writer-a".to_vec())
    );
    assert_eq!(
        stored_a.external_ids.get(ACTOR_UID_EXTERNAL_ID_KEY),
        Some(&b"uid-writer-a".to_vec())
    );

    // K8sServiceAccount with UID stamps username + uid.
    let commit_b_id = backend
        .write_commit(with_bearer(
            WriteCommitRequest {
                project_id: "attr-proj".to_string(),
                commit: Some(make_spoofed_commit("commit-b-k8s-with-uid")),
            },
            &k8s_with_uid,
        ))
        .await
        .expect("K8sServiceAccount (with UID) WriteCommit should succeed")
        .into_inner()
        .commit_id;
    let stored_b = backend
        .read_commit(with_bearer(
            ReadCommitRequest {
                project_id: "attr-proj".to_string(),
                commit_id: commit_b_id,
            },
            "static-matrix-secret",
        ))
        .await
        .unwrap()
        .into_inner()
        .commit
        .unwrap();
    assert_eq!(
        stored_b.external_ids.get(ACTOR_SUB_EXTERNAL_ID_KEY),
        Some(&b"system:serviceaccount:ci:runner".to_vec())
    );
    assert_eq!(
        stored_b.external_ids.get(ACTOR_UID_EXTERNAL_ID_KEY),
        Some(&b"k8s-uid-55".to_vec())
    );

    // K8sServiceAccount without UID stamps username and strips spoofed actor-uid.
    let commit_c_id = backend
        .write_commit(with_bearer(
            WriteCommitRequest {
                project_id: "attr-proj".to_string(),
                commit: Some(make_spoofed_commit("commit-c-k8s-no-uid")),
            },
            &k8s_no_uid,
        ))
        .await
        .expect("K8sServiceAccount (without UID) WriteCommit should succeed")
        .into_inner()
        .commit_id;
    let stored_c = backend
        .read_commit(with_bearer(
            ReadCommitRequest {
                project_id: "attr-proj".to_string(),
                commit_id: commit_c_id,
            },
            "static-matrix-secret",
        ))
        .await
        .unwrap()
        .into_inner()
        .commit
        .unwrap();
    assert_eq!(
        stored_c.external_ids.get(ACTOR_SUB_EXTERNAL_ID_KEY),
        Some(&b"system:serviceaccount:ci:minimal".to_vec())
    );
    assert!(
        !stored_c
            .external_ids
            .contains_key(ACTOR_UID_EXTERNAL_ID_KEY)
    );

    // OidcUser stamps sub and clears spoofed actor-uid.
    let commit_d_id = backend
        .write_commit(with_bearer(
            WriteCommitRequest {
                project_id: "attr-proj".to_string(),
                commit: Some(make_spoofed_commit("commit-d-oidc-user")),
            },
            &user_jwt,
        ))
        .await
        .expect("OidcUser WriteCommit should succeed")
        .into_inner()
        .commit_id;
    let stored_d = backend
        .read_commit(with_bearer(
            ReadCommitRequest {
                project_id: "attr-proj".to_string(),
                commit_id: commit_d_id,
            },
            "static-matrix-secret",
        ))
        .await
        .unwrap()
        .into_inner()
        .commit
        .unwrap();
    assert_eq!(
        stored_d.external_ids.get(ACTOR_SUB_EXTERNAL_ID_KEY),
        Some(&b"human@example.com".to_vec())
    );
    assert!(
        !stored_d
            .external_ids
            .contains_key(ACTOR_UID_EXTERNAL_ID_KEY)
    );

    // StaticToken strips both spoofed actor keys while preserving unrelated external_ids.
    let mut commit_e = make_spoofed_commit("commit-e-static-token");
    commit_e
        .external_ids
        .insert("git-sha1".to_string(), vec![0xab; 20]);
    let commit_e_id = backend
        .write_commit(with_bearer(
            WriteCommitRequest {
                project_id: "attr-proj".to_string(),
                commit: Some(commit_e),
            },
            "static-matrix-secret",
        ))
        .await
        .expect("StaticToken WriteCommit should succeed")
        .into_inner()
        .commit_id;
    let stored_e = backend
        .read_commit(with_bearer(
            ReadCommitRequest {
                project_id: "attr-proj".to_string(),
                commit_id: commit_e_id,
            },
            "static-matrix-secret",
        ))
        .await
        .unwrap()
        .into_inner()
        .commit
        .unwrap();
    assert!(
        !stored_e
            .external_ids
            .contains_key(ACTOR_SUB_EXTERNAL_ID_KEY)
    );
    assert!(
        !stored_e
            .external_ids
            .contains_key(ACTOR_UID_EXTERNAL_ID_KEY)
    );
    assert_eq!(stored_e.external_ids.get("git-sha1"), Some(&vec![0xab; 20]));
}

#[tokio::test]
async fn k8s_tokenreview_validates_response_audiences_when_configured() {
    let k8s = MockK8sServer::start(None).await;
    let tok_matching_aud = make_k8s_sa_jwt("tok-matching-aud");
    let tok_mismatched_aud = make_k8s_sa_jwt("tok-mismatched-aud");
    let tok_empty_aud = make_k8s_sa_jwt("tok-empty-aud");
    let tok_omitted_aud = make_k8s_sa_jwt("tok-omitted-aud");
    k8s.register_token_with_response_audiences(
        &tok_matching_aud,
        "system:serviceaccount:jj:matched",
        Some("uid-1"),
        None,
        Some(vec!["other-aud".to_string(), "jj-server".to_string()]),
    );
    k8s.register_token_with_response_audiences(
        &tok_mismatched_aud,
        "system:serviceaccount:jj:wrong-aud",
        Some("uid-2"),
        None,
        Some(vec!["different-aud".to_string()]),
    );
    k8s.register_token_with_response_audiences(
        &tok_empty_aud,
        "system:serviceaccount:jj:legacy",
        Some("uid-3"),
        None,
        Some(vec![]),
    );
    k8s.register_token_with_response_audiences(
        &tok_omitted_aud,
        "system:serviceaccount:jj:legacy-omitted",
        Some("uid-4"),
        None,
        None,
    );

    let cfg = K8sTokenReviewConfig::new(&k8s.base_url, "jj-server");
    let auth_layer = ServerAuthLayer::new(ServerAuthConfig {
        k8s_tokenreview: Some(cfg),
        ..Default::default()
    })
    .unwrap();
    let srv = TestGrpcServer::start(auth_layer).await;
    let mut backend = BackendServiceClient::new(srv.channel.clone());

    // Response containing the configured audience succeeds.
    backend
        .read_commit(with_bearer(ReadCommitRequest::default(), &tok_matching_aud))
        .await
        .expect("matching status.audiences should succeed");
    assert_eq!(k8s.requests(), 1);

    // Response reporting non-empty `status.audiences` without the configured audience fails closed
    // even when `authenticated: true`; repeated calls stay rejected via the short-lived negative
    // cache without issuing extra TokenReview POSTs or ever populating the positive cache.
    for _ in 0..2 {
        let err = backend
            .read_commit(with_bearer(
                ReadCommitRequest::default(),
                &tok_mismatched_aud,
            ))
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::Unauthenticated);
        assert_eq!(k8s.requests(), 2);
    }

    // Empty or omitted `status.audiences` (non-audience-aware authenticators) must also fail
    // closed because Kubernetes TokenReview always requires a configured audience.
    for (label, tok, expected_requests) in [
        ("tok-empty-aud", tok_empty_aud.as_str(), 3),
        ("tok-omitted-aud", tok_omitted_aud.as_str(), 4),
    ] {
        let err = backend
            .read_commit(with_bearer(ReadCommitRequest::default(), tok))
            .await
            .unwrap_err();
        assert_eq!(
            err.code(),
            Code::Unauthenticated,
            "{label} must fail closed when audience is configured"
        );
        assert_eq!(k8s.requests(), expected_requests);
    }

    // Constructing a Kubernetes TokenReview validator with an empty or whitespace audience fails
    // closed.
    for blank in ["", "   "] {
        assert!(
            K8sTokenReviewValidator::new(K8sTokenReviewConfig::new(&k8s.base_url, blank)).is_err(),
            "blank audience {blank:?} must fail closed"
        );
    }
}

mod test_https {
    use std::io::{Read as _, Write as _};
    use std::net::{SocketAddr, TcpListener as StdTcpListener, TcpStream};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::thread::JoinHandle;
    use std::time::Duration;

    use aws_lc_rs::rand::SystemRandom;
    use aws_lc_rs::signature::{ECDSA_P256_SHA256_ASN1_SIGNING, EcdsaKeyPair, KeyPair as _};
    use base64::Engine as _;
    use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer};

    const OID_ECDSA_WITH_SHA256: &[u8] = &[0x2a, 0x86, 0x48, 0xce, 0x3d, 0x04, 0x03, 0x02];
    const OID_EC_PUBLIC_KEY: &[u8] = &[0x2a, 0x86, 0x48, 0xce, 0x3d, 0x02, 0x01];
    const OID_PRIME256V1: &[u8] = &[0x2a, 0x86, 0x48, 0xce, 0x3d, 0x03, 0x01, 0x07];
    const OID_COMMON_NAME: &[u8] = &[0x55, 0x04, 0x03];
    const OID_KEY_USAGE: &[u8] = &[0x55, 0x1d, 0x0f];
    const OID_SUBJECT_ALT_NAME: &[u8] = &[0x55, 0x1d, 0x11];
    const OID_BASIC_CONSTRAINTS: &[u8] = &[0x55, 0x1d, 0x13];
    const OID_EXT_KEY_USAGE: &[u8] = &[0x55, 0x1d, 0x25];
    const OID_SERVER_AUTH: &[u8] = &[0x2b, 0x06, 0x01, 0x05, 0x05, 0x07, 0x03, 0x01];

    fn der_tlv(tag: u8, content: &[u8]) -> Vec<u8> {
        let mut out = Vec::with_capacity(content.len() + 6);
        out.push(tag);
        let len = content.len();
        if len < 128 {
            out.push(len as u8);
        } else {
            let bytes = len.to_be_bytes();
            let first_nonzero = bytes
                .iter()
                .position(|&b| b != 0)
                .unwrap_or(bytes.len() - 1);
            let len_bytes = &bytes[first_nonzero..];
            out.push(0x80 | (len_bytes.len() as u8));
            out.extend_from_slice(len_bytes);
        }
        out.extend_from_slice(content);
        out
    }

    fn der_seq(parts: &[&[u8]]) -> Vec<u8> {
        let mut body = Vec::new();
        for p in parts {
            body.extend_from_slice(p);
        }
        der_tlv(0x30, &body)
    }

    fn der_set(parts: &[&[u8]]) -> Vec<u8> {
        let mut body = Vec::new();
        for p in parts {
            body.extend_from_slice(p);
        }
        der_tlv(0x31, &body)
    }

    fn der_oid(oid: &[u8]) -> Vec<u8> {
        der_tlv(0x06, oid)
    }

    fn der_octet_string(bytes: &[u8]) -> Vec<u8> {
        der_tlv(0x04, bytes)
    }

    fn der_bit_string(unused_bits: u8, bytes: &[u8]) -> Vec<u8> {
        let mut content = Vec::with_capacity(bytes.len() + 1);
        content.push(unused_bits);
        content.extend_from_slice(bytes);
        der_tlv(0x03, &content)
    }

    fn der_positive_int(bytes: &[u8]) -> Vec<u8> {
        let trimmed = match bytes.iter().position(|&b| b != 0) {
            Some(idx) => &bytes[idx..],
            None => &[0],
        };
        let mut content = Vec::with_capacity(trimmed.len() + 1);
        if trimmed[0] & 0x80 != 0 {
            content.push(0x00);
        }
        content.extend_from_slice(trimmed);
        der_tlv(0x02, &content)
    }

    fn der_cn_name(cn: &str) -> Vec<u8> {
        let attr = der_seq(&[&der_oid(OID_COMMON_NAME), &der_tlv(0x0c, cn.as_bytes())]);
        let rdn = der_set(&[&attr]);
        der_seq(&[&rdn])
    }

    fn der_ec_spki(public_key_sec1: &[u8]) -> Vec<u8> {
        let alg = der_seq(&[&der_oid(OID_EC_PUBLIC_KEY), &der_oid(OID_PRIME256V1)]);
        let pk = der_bit_string(0, public_key_sec1);
        der_seq(&[&alg, &pk])
    }

    fn der_extension(oid: &[u8], critical: bool, extn_value: &[u8]) -> Vec<u8> {
        let oid_der = der_oid(oid);
        let val_der = der_octet_string(extn_value);
        if critical {
            let crit_der = [0x01, 0x01, 0xff];
            der_seq(&[&oid_der, &crit_der, &val_der])
        } else {
            der_seq(&[&oid_der, &val_der])
        }
    }

    fn sign_x509_v3(
        serial: &[u8],
        issuer_cn: &str,
        subject_cn: &str,
        subject_pub_sec1: &[u8],
        extensions: &[Vec<u8>],
        signer: &EcdsaKeyPair,
        rng: &SystemRandom,
    ) -> Vec<u8> {
        // Explicit [0] version v3 (INTEGER 2).
        let version = der_tlv(0xa0, &der_positive_int(&[0x02]));
        let serial_der = der_positive_int(serial);
        // RFC 5758 Section 3.2: ECDSA AlgorithmIdentifier omits parameters.
        let sig_alg = der_seq(&[&der_oid(OID_ECDSA_WITH_SHA256)]);
        let issuer = der_cn_name(issuer_cn);
        let validity = der_seq(&[
            &der_tlv(0x17, b"200101000000Z"),
            &der_tlv(0x17, b"491231235959Z"),
        ]);
        let subject = der_cn_name(subject_cn);
        let spki = der_ec_spki(subject_pub_sec1);
        let ext_refs: Vec<&[u8]> = extensions.iter().map(Vec::as_slice).collect();
        let exts_seq = der_seq(&ext_refs);
        let exts_tagged = der_tlv(0xa3, &exts_seq);

        let tbs = der_seq(&[
            &version,
            &serial_der,
            &sig_alg,
            &issuer,
            &validity,
            &subject,
            &spki,
            &exts_tagged,
        ]);
        let sig = signer.sign(rng, &tbs).expect("sign X.509 certificate");
        let sig_bits = der_bit_string(0, sig.as_ref());
        der_seq(&[&tbs, &sig_alg, &sig_bits])
    }

    fn der_to_cert_pem(der: &[u8]) -> String {
        let b64 = base64::engine::general_purpose::STANDARD.encode(der);
        let mut pem = String::from("-----BEGIN CERTIFICATE-----\n");
        for chunk in b64.as_bytes().chunks(64) {
            pem.push_str(std::str::from_utf8(chunk).unwrap());
            pem.push('\n');
        }
        pem.push_str("-----END CERTIFICATE-----\n");
        pem
    }

    pub(super) struct EphemeralPki {
        pub(super) ca_cert_der: Vec<u8>,
        pub(super) ca_cert_pem: String,
        pub(super) leaf_cert_der: Vec<u8>,
        pub(super) leaf_key_pkcs8_der: Vec<u8>,
        pub(super) unrelated_ca_pem: String,
    }

    impl EphemeralPki {
        /// Generates a fresh in-memory P-256 Root CA, loopback server leaf cert
        /// (`IP:127.0.0.1`, `DNS:localhost`), and an unrelated P-256 Root CA so no static private
        /// keys are ever committed to source.
        pub(super) fn generate() -> Self {
            let rng = SystemRandom::new();
            let ca_pkcs8 = EcdsaKeyPair::generate_pkcs8(&ECDSA_P256_SHA256_ASN1_SIGNING, &rng)
                .expect("generate CA P-256 key");
            let ca_kp =
                EcdsaKeyPair::from_pkcs8(&ECDSA_P256_SHA256_ASN1_SIGNING, ca_pkcs8.as_ref())
                    .expect("load CA P-256 key");

            let ca_bc = der_extension(
                OID_BASIC_CONSTRAINTS,
                true,
                &der_seq(&[&[0x01, 0x01, 0xff]]),
            );
            // KeyUsage bit 5 (`keyCertSign`): 0x04 with 2 trailing unused bits.
            let ca_ku = der_extension(OID_KEY_USAGE, true, &der_bit_string(2, &[0x04]));
            let ca_cert_der = sign_x509_v3(
                &[0x01],
                "jj-server-test-ca",
                "jj-server-test-ca",
                ca_kp.public_key().as_ref(),
                &[ca_bc, ca_ku],
                &ca_kp,
                &rng,
            );

            let leaf_pkcs8 = EcdsaKeyPair::generate_pkcs8(&ECDSA_P256_SHA256_ASN1_SIGNING, &rng)
                .expect("generate leaf P-256 key");
            let leaf_kp =
                EcdsaKeyPair::from_pkcs8(&ECDSA_P256_SHA256_ASN1_SIGNING, leaf_pkcs8.as_ref())
                    .expect("load leaf P-256 key");

            let leaf_bc = der_extension(OID_BASIC_CONSTRAINTS, false, &der_seq(&[]));
            // KeyUsage bit 0 (`digitalSignature`): 0x80 with 7 trailing unused bits.
            let leaf_ku = der_extension(OID_KEY_USAGE, true, &der_bit_string(7, &[0x80]));
            let leaf_eku = der_extension(
                OID_EXT_KEY_USAGE,
                false,
                &der_seq(&[&der_oid(OID_SERVER_AUTH)]),
            );
            let san_ip = der_tlv(0x87, &[127, 0, 0, 1]);
            let san_dns = der_tlv(0x82, b"localhost");
            let leaf_san =
                der_extension(OID_SUBJECT_ALT_NAME, false, &der_seq(&[&san_ip, &san_dns]));
            let leaf_cert_der = sign_x509_v3(
                &[0x02],
                "jj-server-test-ca",
                "localhost",
                leaf_kp.public_key().as_ref(),
                &[leaf_bc, leaf_ku, leaf_eku, leaf_san],
                &ca_kp,
                &rng,
            );

            let unrelated_pkcs8 =
                EcdsaKeyPair::generate_pkcs8(&ECDSA_P256_SHA256_ASN1_SIGNING, &rng)
                    .expect("generate unrelated CA P-256 key");
            let unrelated_kp =
                EcdsaKeyPair::from_pkcs8(&ECDSA_P256_SHA256_ASN1_SIGNING, unrelated_pkcs8.as_ref())
                    .expect("load unrelated CA P-256 key");
            let unrelated_bc = der_extension(
                OID_BASIC_CONSTRAINTS,
                true,
                &der_seq(&[&[0x01, 0x01, 0xff]]),
            );
            let unrelated_ku = der_extension(OID_KEY_USAGE, true, &der_bit_string(2, &[0x04]));
            let unrelated_ca_der = sign_x509_v3(
                &[0x03],
                "jj-server-unrelated-ca",
                "jj-server-unrelated-ca",
                unrelated_kp.public_key().as_ref(),
                &[unrelated_bc, unrelated_ku],
                &unrelated_kp,
                &rng,
            );

            Self {
                ca_cert_pem: der_to_cert_pem(&ca_cert_der),
                ca_cert_der,
                leaf_cert_der,
                leaf_key_pkcs8_der: leaf_pkcs8.as_ref().to_vec(),
                unrelated_ca_pem: der_to_cert_pem(&unrelated_ca_der),
            }
        }
    }

    type RequestHandler = dyn Fn(&str, &str, &[u8]) -> (u16, String) + Send + Sync + 'static;

    pub(super) struct LoopbackHttpsServer {
        addr: SocketAddr,
        requests: Arc<AtomicUsize>,
        tls_handshake_errors: Arc<AtomicUsize>,
        shutdown: Arc<AtomicBool>,
        thread: Option<JoinHandle<()>>,
    }

    impl LoopbackHttpsServer {
        pub(super) fn start(pki: &EphemeralPki, handler: Arc<RequestHandler>) -> Self {
            let tls_config = Arc::new(
                rustls::ServerConfig::builder_with_provider(Arc::new(
                    rustls::crypto::ring::default_provider(),
                ))
                .with_safe_default_protocol_versions()
                .expect("default TLS protocol versions")
                .with_no_client_auth()
                .with_single_cert(
                    vec![
                        CertificateDer::from(pki.leaf_cert_der.clone()),
                        CertificateDer::from(pki.ca_cert_der.clone()),
                    ],
                    PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(pki.leaf_key_pkcs8_der.clone())),
                )
                .expect("valid loopback HTTPS certificate chain"),
            );

            let listener = StdTcpListener::bind("127.0.0.1:0").expect("bind loopback HTTPS");
            let addr = listener.local_addr().expect("loopback HTTPS local addr");
            let requests = Arc::new(AtomicUsize::new(0));
            let tls_handshake_errors = Arc::new(AtomicUsize::new(0));
            let shutdown = Arc::new(AtomicBool::new(false));

            let requests_clone = Arc::clone(&requests);
            let tls_errors_clone = Arc::clone(&tls_handshake_errors);
            let shutdown_clone = Arc::clone(&shutdown);
            let thread = std::thread::spawn(move || {
                while !shutdown_clone.load(Ordering::Acquire) {
                    let stream = match listener.accept() {
                        Ok((stream, _)) => stream,
                        Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                        Err(_) => break,
                    };
                    if shutdown_clone.load(Ordering::Acquire) {
                        break;
                    }
                    handle_tls_connection(
                        stream,
                        &tls_config,
                        &handler,
                        &requests_clone,
                        &tls_errors_clone,
                    );
                }
            });

            Self {
                addr,
                requests,
                tls_handshake_errors,
                shutdown,
                thread: Some(thread),
            }
        }

        pub(super) fn base_url(&self) -> String {
            format!("https://{}", self.addr)
        }

        pub(super) fn requests(&self) -> usize {
            self.requests.load(Ordering::SeqCst)
        }

        pub(super) fn tls_handshake_errors(&self) -> usize {
            self.tls_handshake_errors.load(Ordering::SeqCst)
        }
    }

    impl Drop for LoopbackHttpsServer {
        fn drop(&mut self) {
            self.shutdown.store(true, Ordering::Release);
            let _ = TcpStream::connect_timeout(&self.addr, Duration::from_millis(200));
            if let Some(handle) = self.thread.take() {
                let _ = handle.join();
            }
        }
    }

    fn handle_tls_connection(
        mut stream: TcpStream,
        tls_config: &Arc<rustls::ServerConfig>,
        handler: &Arc<RequestHandler>,
        requests: &AtomicUsize,
        tls_handshake_errors: &AtomicUsize,
    ) {
        const MAX_REQ_BYTES: usize = 64 * 1024;
        let timeout = Some(Duration::from_secs(2));
        let _ = stream.set_read_timeout(timeout);
        let _ = stream.set_write_timeout(timeout);

        let Ok(mut conn) = rustls::ServerConnection::new(Arc::clone(tls_config)) else {
            return;
        };
        while conn.is_handshaking() {
            match conn.complete_io(&mut stream) {
                Ok((0, 0)) => {
                    tls_handshake_errors.fetch_add(1, Ordering::SeqCst);
                    return;
                }
                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(_) => {
                    tls_handshake_errors.fetch_add(1, Ordering::SeqCst);
                    return;
                }
                Ok(_) => {}
            }
        }
        let mut tls = rustls::Stream::new(&mut conn, &mut stream);
        let mut buf = Vec::new();
        let mut chunk = [0u8; 4096];

        let header_end = loop {
            match tls.read(&mut chunk) {
                Ok(0) | Err(_) => return,
                Ok(n) => {
                    if buf.len() + n > MAX_REQ_BYTES {
                        return;
                    }
                    buf.extend_from_slice(&chunk[..n]);
                    if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                        break pos + 4;
                    }
                }
            }
        };

        let (method, path, content_length) = {
            let Ok(header_str) = std::str::from_utf8(&buf[..header_end]) else {
                return;
            };
            let mut lines = header_str.split("\r\n");
            let Some(request_line) = lines.next() else {
                return;
            };
            let mut req_parts = request_line.split_whitespace();
            let (Some(method), Some(path)) = (req_parts.next(), req_parts.next()) else {
                return;
            };
            let content_length: usize = lines
                .find_map(|line| {
                    let (name, val) = line.split_once(':')?;
                    name.eq_ignore_ascii_case("content-length")
                        .then(|| val.trim().parse::<usize>().ok())
                        .flatten()
                })
                .unwrap_or(0);
            (method.to_string(), path.to_string(), content_length)
        };
        if header_end.saturating_add(content_length) > MAX_REQ_BYTES {
            return;
        }
        while buf.len() < header_end + content_length {
            match tls.read(&mut chunk) {
                Ok(0) | Err(_) => return,
                Ok(n) => {
                    if buf.len() + n > MAX_REQ_BYTES {
                        return;
                    }
                    buf.extend_from_slice(&chunk[..n]);
                }
            }
        }

        requests.fetch_add(1, Ordering::SeqCst);
        let body = &buf[header_end..header_end + content_length];
        let (status, resp_body) = handler(&method, &path, body);
        let reason = match status {
            200 => "OK",
            201 => "Created",
            404 => "Not Found",
            _ => "Error",
        };
        let response = format!(
            "HTTP/1.1 {status} {reason}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{resp_body}",
            resp_body.len()
        );
        if tls.write_all(response.as_bytes()).is_err() || tls.flush().is_err() {
            return;
        }
        conn.send_close_notify();
        while conn.wants_write() {
            if matches!(conn.write_tls(&mut stream), Ok(0) | Err(_)) {
                break;
            }
        }
        let _ = stream.flush();
    }
}

#[tokio::test]
async fn oidc_enforces_custom_ca_cert_over_loopback_https() {
    use std::io::Write as _;

    let pki = test_https::EphemeralPki::generate();
    let mut ca_file = tempfile::NamedTempFile::new().unwrap();
    ca_file.write_all(pki.ca_cert_pem.as_bytes()).unwrap();
    let mut unrelated_ca_file = tempfile::NamedTempFile::new().unwrap();
    unrelated_ca_file
        .write_all(pki.unrelated_ca_pem.as_bytes())
        .unwrap();

    let key = TestSigningKey::generate_rs256("https-ca-kid-1");
    let jwks_json = serde_json::to_string(&JwkSet {
        keys: vec![key.jwk.clone()],
    })
    .unwrap();
    let issuer_slot: Arc<RwLock<String>> = Arc::new(RwLock::new(String::new()));
    let issuer_for_handler = Arc::clone(&issuer_slot);
    let https = test_https::LoopbackHttpsServer::start(
        &pki,
        Arc::new(move |method, path, _body| {
            let issuer = issuer_for_handler.read().unwrap().clone();
            match (method, path) {
                ("GET", "/.well-known/openid-configuration") => (
                    200,
                    json!({
                        "issuer": issuer,
                        "jwks_uri": format!("{issuer}/jwks.json"),
                    })
                    .to_string(),
                ),
                ("GET", "/jwks.json") => (200, jwks_json.clone()),
                _ => (404, r#"{"error":"not found"}"#.to_string()),
            }
        }),
    );
    let issuer = https.base_url();
    *issuer_slot.write().unwrap() = issuer.clone();

    let jwt = key.sign(&json!({
        "iss": issuer,
        "aud": "jj-server",
        "sub": "oidc-https-actor",
        "exp": now_unix_secs() + 300,
    }));

    // Run negative cases before the positive case so the subsequent matching-CA request provides
    // a strict happens-before barrier on the single-threaded accept loop proving both negative
    // attempts terminated inside TLS handshake without reaching HTTP.
    let mut unrelated_cfg = OidcAuthConfig::new(&issuer, "jj-server");
    unrelated_cfg.ca_cert = Some(unrelated_ca_file.path().to_path_buf());
    let unrelated_srv = TestGrpcServer::start(
        ServerAuthLayer::new(ServerAuthConfig {
            oidc: Some(unrelated_cfg),
            ..Default::default()
        })
        .unwrap(),
    )
    .await;
    let mut unrelated_client = BackendServiceClient::new(unrelated_srv.channel.clone());
    let err = unrelated_client
        .read_commit(with_bearer(ReadCommitRequest::default(), &jwt))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::Unavailable);
    assert!(
        err.metadata()
            .get(jj_server_common::CALLER_KEY_HEADER)
            .is_none()
    );
    assert_eq!(https.requests(), 0);

    // Default system roots (`ca_cert: None`) also reject the private test CA and fail closed.
    let no_ca_cfg = OidcAuthConfig::new(&issuer, "jj-server");
    let no_ca_srv = TestGrpcServer::start(
        ServerAuthLayer::new(ServerAuthConfig {
            oidc: Some(no_ca_cfg),
            ..Default::default()
        })
        .unwrap(),
    )
    .await;
    let mut no_ca_client = BackendServiceClient::new(no_ca_srv.channel.clone());
    let err = no_ca_client
        .read_commit(with_bearer(ReadCommitRequest::default(), &jwt))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::Unavailable);
    assert!(
        err.metadata()
            .get(jj_server_common::CALLER_KEY_HEADER)
            .is_none()
    );
    assert_eq!(https.requests(), 0);

    // Matching custom CA succeeds across HTTPS discovery, JWKS fetch, and JWT verification.
    let mut matching_cfg = OidcAuthConfig::new(&issuer, "jj-server");
    matching_cfg.ca_cert = Some(ca_file.path().to_path_buf());
    let matching_srv = TestGrpcServer::start(
        ServerAuthLayer::new(ServerAuthConfig {
            oidc: Some(matching_cfg),
            ..Default::default()
        })
        .unwrap(),
    )
    .await;
    let mut client = BackendServiceClient::new(matching_srv.channel.clone());
    client
        .read_commit(with_bearer(ReadCommitRequest::default(), &jwt))
        .await
        .expect("OIDC HTTPS handshake with matching custom CA must succeed");
    let id = matching_srv
        .spy
        .take_last_identity()
        .expect("verified OIDC identity");
    assert_eq!(id.subject, "oidc-https-actor");
    assert_eq!(https.requests(), 2);
    assert_eq!(https.tls_handshake_errors(), 2);
}

#[tokio::test]
async fn k8s_tokenreview_enforces_custom_ca_cert_over_loopback_https() {
    use std::io::Write as _;

    let pki = test_https::EphemeralPki::generate();
    let mut ca_file = tempfile::NamedTempFile::new().unwrap();
    ca_file.write_all(pki.ca_cert_pem.as_bytes()).unwrap();
    let mut unrelated_ca_file = tempfile::NamedTempFile::new().unwrap();
    unrelated_ca_file
        .write_all(pki.unrelated_ca_pem.as_bytes())
        .unwrap();

    let https_valid_token = make_k8s_sa_jwt("k8s-https-valid-token");
    let expected_https_token = https_valid_token.clone();
    let https = test_https::LoopbackHttpsServer::start(
        &pki,
        Arc::new(move |method, path, body| {
            if method != "POST" || path != "/apis/authentication.k8s.io/v1/tokenreviews" {
                return (404, r#"{"error":"not found"}"#.to_string());
            }
            let parsed: Value = serde_json::from_slice(body).unwrap_or(Value::Null);
            let token = parsed
                .pointer("/spec/token")
                .and_then(Value::as_str)
                .unwrap_or_default();
            if token == expected_https_token {
                (
                    201,
                    json!({
                        "apiVersion": "authentication.k8s.io/v1",
                        "kind": "TokenReview",
                        "status": {
                            "authenticated": true,
                            "audiences": ["jj-server"],
                            "user": {
                                "username": "system:serviceaccount:tls-ns:runner",
                                "uid": "k8s-https-uid-1"
                            }
                        }
                    })
                    .to_string(),
                )
            } else {
                (
                    201,
                    json!({
                        "apiVersion": "authentication.k8s.io/v1",
                        "kind": "TokenReview",
                        "status": { "authenticated": false }
                    })
                    .to_string(),
                )
            }
        }),
    );
    let base_url = https.base_url();

    // Unrelated custom CA fails closed during the TLS handshake before reaching HTTP.
    let mut unrelated_cfg = K8sTokenReviewConfig::new(&base_url, "jj-server");
    unrelated_cfg.ca_cert = Some(unrelated_ca_file.path().to_path_buf());
    let unrelated_srv = TestGrpcServer::start(
        ServerAuthLayer::new(ServerAuthConfig {
            k8s_tokenreview: Some(unrelated_cfg),
            ..Default::default()
        })
        .unwrap(),
    )
    .await;
    let mut unrelated_client = BackendServiceClient::new(unrelated_srv.channel.clone());
    let err = unrelated_client
        .read_commit(with_bearer(
            ReadCommitRequest::default(),
            &https_valid_token,
        ))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::Unavailable);
    assert!(
        err.metadata()
            .get(jj_server_common::CALLER_KEY_HEADER)
            .is_none()
    );
    assert_eq!(https.requests(), 0);

    // Default system roots (`ca_cert: None`) also fail closed against the private test CA.
    let no_ca_cfg = K8sTokenReviewConfig::new(&base_url, "jj-server");
    let no_ca_srv = TestGrpcServer::start(
        ServerAuthLayer::new(ServerAuthConfig {
            k8s_tokenreview: Some(no_ca_cfg),
            ..Default::default()
        })
        .unwrap(),
    )
    .await;
    let mut no_ca_client = BackendServiceClient::new(no_ca_srv.channel.clone());
    let err = no_ca_client
        .read_commit(with_bearer(
            ReadCommitRequest::default(),
            &https_valid_token,
        ))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::Unavailable);
    assert!(
        err.metadata()
            .get(jj_server_common::CALLER_KEY_HEADER)
            .is_none()
    );
    assert_eq!(https.requests(), 0);

    // Matching custom CA succeeds over HTTPS TokenReview POST and synchronizes both prior
    // negative TLS handshake failures on the single-threaded accept loop.
    let mut matching_cfg = K8sTokenReviewConfig::new(&base_url, "jj-server");
    matching_cfg.ca_cert = Some(ca_file.path().to_path_buf());
    let matching_srv = TestGrpcServer::start(
        ServerAuthLayer::new(ServerAuthConfig {
            k8s_tokenreview: Some(matching_cfg),
            ..Default::default()
        })
        .unwrap(),
    )
    .await;
    let mut client = BackendServiceClient::new(matching_srv.channel.clone());
    client
        .read_commit(with_bearer(
            ReadCommitRequest::default(),
            &https_valid_token,
        ))
        .await
        .expect("K8s TokenReview HTTPS handshake with matching custom CA must succeed");
    let id = matching_srv
        .spy
        .take_last_identity()
        .expect("verified K8s identity");
    assert_eq!(id.subject, "system:serviceaccount:tls-ns:runner");
    assert_eq!(id.actor_uid.as_deref(), Some("k8s-https-uid-1"));
    assert_eq!(https.requests(), 1);
    assert_eq!(https.tls_handshake_errors(), 2);
}

#[tokio::test]
async fn server_auth_emits_verified_caller_headers_for_rotating_oidc_and_k8s_and_omits_for_static_or_errors()
 {
    let key1 = TestSigningKey::generate_rs256("rot-k1");
    let key2 = TestSigningKey::generate_rs256("rot-k2");
    let oidc = MockOidcServer::start(vec![key1.jwk.clone(), key2.jwk.clone()]).await;
    let k8s = MockK8sServer::start(None).await;
    let k8s_rot_1 = make_k8s_sa_jwt("k8s-rot-1");
    let k8s_rot_2 = make_k8s_sa_jwt("k8s-rot-2");
    {
        let mut tokens = k8s.state.valid_tokens.write().unwrap();
        for tok in [&k8s_rot_1, &k8s_rot_2] {
            tokens.insert(
                tok.clone(),
                MockK8sReviewEntry {
                    username: "system:serviceaccount:dev:ci-runner".to_string(),
                    uid: Some("k8s-uid-rot".to_string()),
                    required_audience: Some("jj-server".to_string()),
                    response_audiences: Some(vec!["jj-server".to_string()]),
                },
            );
        }
    }

    let static_tokens =
        BearerAuthInterceptor::try_from_tokens(["static-secret".to_string()]).unwrap();
    let srv = TestGrpcServer::start(
        ServerAuthLayer::new(ServerAuthConfig {
            static_tokens,
            oidc: Some(OidcAuthConfig::new(&oidc.issuer, "jj-server")),
            k8s_tokenreview: Some(K8sTokenReviewConfig::new(&k8s.base_url, "jj-server")),
        })
        .unwrap(),
    )
    .await;
    let mut backend = BackendServiceClient::new(srv.channel.clone());

    let now = now_unix_secs();
    // 1. Two rotated OIDC JWTs (different `kid`, `jti`, `exp`) for the same actor emit the exact
    //    same 64-char hex `x-jj-server-caller-key` and a clamped TTL in `1..=30`.
    let jwt_v1 = key1.sign(&json!({
        "iss": oidc.issuer,
        "aud": "jj-server",
        "sub": "actor/dev/alice",
        "jti": "rot-1",
        "exp": now + 300,
        "actor.ate.dev": { "atespace": "dev", "actorName": "alice", "actorUID": "uid-alice" }
    }));
    let jwt_v2 = key2.sign(&json!({
        "iss": oidc.issuer,
        "aud": "jj-server",
        "sub": "actor/dev/alice",
        "jti": "rot-2",
        "exp": now + 900,
        "actor.ate.dev": { "atespace": "dev", "actorName": "alice", "actorUID": "uid-alice" }
    }));
    let resp_v1 = backend
        .read_commit(with_bearer(ReadCommitRequest::default(), &jwt_v1))
        .await
        .unwrap();
    let resp_v2 = backend
        .read_commit(with_bearer(ReadCommitRequest::default(), &jwt_v2))
        .await
        .unwrap();
    let key_v1 = resp_v1
        .metadata()
        .get(jj_server_common::CALLER_KEY_HEADER)
        .expect("OIDC v1 must emit caller key")
        .to_str()
        .unwrap()
        .to_string();
    let key_v2 = resp_v2
        .metadata()
        .get(jj_server_common::CALLER_KEY_HEADER)
        .expect("OIDC v2 must emit caller key")
        .to_str()
        .unwrap()
        .to_string();
    assert!(jj_server_common::is_valid_caller_key_hex(&key_v1));
    assert_eq!(key_v1, key_v2, "rotated OIDC JWTs must share caller key");
    let ttl_v1: u64 = resp_v1
        .metadata()
        .get(jj_server_common::CALLER_TTL_SECS_HEADER)
        .unwrap()
        .to_str()
        .unwrap()
        .parse()
        .unwrap();
    assert!(
        (1..=jj_server_common::MAX_CALLER_IDENTITY_TTL_SECS).contains(&ttl_v1),
        "expected TTL in 1..=30, got {ttl_v1}"
    );

    // 2. `worker-for-actor: true` for the same `sub` emits a distinct caller key on read, and
    //    omits headers when rejected with PERMISSION_DENIED on write.
    let worker_jwt = key1.sign(&json!({
        "iss": oidc.issuer,
        "aud": "jj-server",
        "sub": "actor/dev/alice",
        "exp": now + 300,
        "actor.ate.dev": { "atespace": "dev", "actorName": "alice", "actorUID": "uid-alice" },
        "worker-for-actor": true
    }));
    let worker_resp = backend
        .read_commit(with_bearer(ReadCommitRequest::default(), &worker_jwt))
        .await
        .unwrap();
    let worker_key = worker_resp
        .metadata()
        .get(jj_server_common::CALLER_KEY_HEADER)
        .unwrap()
        .to_str()
        .unwrap()
        .to_string();
    assert_ne!(
        worker_key, key_v1,
        "worker-for-actor token must get a distinct caller key"
    );
    let write_err = backend
        .write_commit(with_bearer(WriteCommitRequest::default(), &worker_jwt))
        .await
        .unwrap_err();
    assert_eq!(write_err.code(), Code::PermissionDenied);
    assert!(
        write_err
            .metadata()
            .get(jj_server_common::CALLER_KEY_HEADER)
            .is_none()
    );

    // 3. Expiring leeway JWT (`exp <= now` accepted within default 60s leeway) emits `ttl = 0`.
    let leeway_jwt = key1.sign(&json!({
        "iss": oidc.issuer,
        "aud": "jj-server",
        "sub": "actor/dev/alice",
        "exp": now.saturating_sub(5),
        "actor.ate.dev": { "atespace": "dev", "actorName": "alice", "actorUID": "uid-alice" }
    }));
    let leeway_resp = backend
        .read_commit(with_bearer(ReadCommitRequest::default(), &leeway_jwt))
        .await
        .unwrap();
    assert_eq!(
        leeway_resp
            .metadata()
            .get(jj_server_common::CALLER_KEY_HEADER)
            .unwrap()
            .to_str()
            .unwrap(),
        key_v1
    );
    assert_eq!(
        leeway_resp
            .metadata()
            .get(jj_server_common::CALLER_TTL_SECS_HEADER)
            .unwrap()
            .to_str()
            .unwrap(),
        "0"
    );

    // 4. Two rotated Kubernetes ServiceAccount tokens for the same `(username, uid)` emit the
    //    exact same caller key and valid TTL.
    let k8s_r1 = backend
        .read_commit(with_bearer(ReadCommitRequest::default(), &k8s_rot_1))
        .await
        .unwrap();
    let k8s_r2 = backend
        .read_commit(with_bearer(ReadCommitRequest::default(), &k8s_rot_2))
        .await
        .unwrap();
    let k8s_k1 = k8s_r1
        .metadata()
        .get(jj_server_common::CALLER_KEY_HEADER)
        .unwrap()
        .to_str()
        .unwrap()
        .to_string();
    let k8s_k2 = k8s_r2
        .metadata()
        .get(jj_server_common::CALLER_KEY_HEADER)
        .unwrap()
        .to_str()
        .unwrap()
        .to_string();
    assert!(jj_server_common::is_valid_caller_key_hex(&k8s_k1));
    assert_eq!(k8s_k1, k8s_k2);
    assert_ne!(k8s_k1, key_v1);
    let k8s_ttl: u64 = k8s_r1
        .metadata()
        .get(jj_server_common::CALLER_TTL_SECS_HEADER)
        .unwrap()
        .to_str()
        .unwrap()
        .parse()
        .unwrap();
    assert!((1..=jj_server_common::MAX_CALLER_IDENTITY_TTL_SECS).contains(&k8s_ttl));

    // 5. Static Bearer tokens omit `x-jj-server-caller-key` so distinct static tokens keep raw-auth
    //    fingerprint isolation in the daemon.
    let static_resp = backend
        .read_commit(with_bearer(ReadCommitRequest::default(), "static-secret"))
        .await
        .unwrap();
    assert!(
        static_resp
            .metadata()
            .get(jj_server_common::CALLER_KEY_HEADER)
            .is_none()
    );
    assert!(
        static_resp
            .metadata()
            .get(jj_server_common::CALLER_TTL_SECS_HEADER)
            .is_none()
    );

    // 6. K8s TokenReview with `cache_ttl == Duration::ZERO` emits `ttl = 0`.
    let zero_cache_validator = K8sTokenReviewValidator::with_cache_ttl(
        K8sTokenReviewConfig::new(&k8s.base_url, "jj-server"),
        Duration::ZERO,
    )
    .unwrap();
    let zero_srv = TestGrpcServer::start(ServerAuthLayer::from_validators(
        BearerAuthInterceptor::default(),
        None,
        Some(zero_cache_validator),
    ))
    .await;
    let mut zero_backend = BackendServiceClient::new(zero_srv.channel.clone());
    let zero_resp = zero_backend
        .read_commit(with_bearer(ReadCommitRequest::default(), &k8s_rot_1))
        .await
        .unwrap();
    assert_eq!(
        zero_resp
            .metadata()
            .get(jj_server_common::CALLER_TTL_SECS_HEADER)
            .unwrap()
            .to_str()
            .unwrap(),
        "0"
    );

    // 7. Inner handler errors (`INVALID_ARGUMENT`) must omit caller cache headers via the
    //    post-handler `grpc_ok` guard even though authentication succeeded.
    let inner_err = backend
        .write_commit(with_bearer(
            WriteCommitRequest {
                commit: None,
                ..Default::default()
            },
            &jwt_v1,
        ))
        .await
        .unwrap_err();
    assert_eq!(inner_err.code(), Code::InvalidArgument);
    assert!(
        inner_err
            .metadata()
            .get(jj_server_common::CALLER_KEY_HEADER)
            .is_none()
    );
    assert!(
        inner_err
            .metadata()
            .get(jj_server_common::CALLER_TTL_SECS_HEADER)
            .is_none()
    );

    // 8. Slow RPCs finishing after the credential's remaining lifetime elapses must recompute
    //    `x-jj-server-caller-ttl-secs` post-handler and emit `"0"` for both OIDC and K8s TokenReview.
    let short_oidc_jwt = key1.sign(&json!({
        "iss": oidc.issuer,
        "aud": "jj-server",
        "sub": "actor/dev/alice",
        "exp": now_unix_secs() + 1,
        "actor.ate.dev": {
            "atespace": "dev",
            "actorName": "alice",
            "actorUID": "uid-alice"
        }
    }));
    srv.spy.set_read_commit_delay(Duration::from_millis(1200));
    let slow_oidc_resp = backend
        .read_commit(with_bearer(ReadCommitRequest::default(), &short_oidc_jwt))
        .await
        .unwrap();
    srv.spy.set_read_commit_delay(Duration::ZERO);
    assert_eq!(
        slow_oidc_resp
            .metadata()
            .get(jj_server_common::CALLER_TTL_SECS_HEADER)
            .unwrap()
            .to_str()
            .unwrap(),
        "0",
        "slow RPC outliving OIDC exp must emit ttl=0"
    );

    let short_k8s_validator = K8sTokenReviewValidator::with_cache_ttl(
        K8sTokenReviewConfig::new(&k8s.base_url, "jj-server"),
        Duration::from_secs(1),
    )
    .unwrap();
    let short_k8s_srv = TestGrpcServer::start(ServerAuthLayer::from_validators(
        BearerAuthInterceptor::default(),
        None,
        Some(short_k8s_validator),
    ))
    .await;
    short_k8s_srv
        .spy
        .set_read_commit_delay(Duration::from_millis(1200));
    let mut short_k8s_backend = BackendServiceClient::new(short_k8s_srv.channel.clone());
    let slow_k8s_resp = short_k8s_backend
        .read_commit(with_bearer(ReadCommitRequest::default(), &k8s_rot_1))
        .await
        .unwrap();
    assert_eq!(
        slow_k8s_resp
            .metadata()
            .get(jj_server_common::CALLER_TTL_SECS_HEADER)
            .unwrap()
            .to_str()
            .unwrap(),
        "0",
        "slow RPC outliving TokenReview cache TTL must emit ttl=0"
    );
}

#[tokio::test]
async fn auth_backend_outages_return_unavailable_while_invalid_credentials_return_unauthenticated()
{
    let key1 = TestSigningKey::generate_es256("outage-k1");
    let key2 = TestSigningKey::generate_es256("outage-k2");
    let oidc = MockOidcServer::start(vec![key1.jwk.clone()]).await;
    let k8s = MockK8sServer::start(None).await;
    let k8s_valid_tok = make_k8s_sa_jwt("k8s-valid-tok");
    let k8s_bad_tok = make_k8s_sa_jwt("k8s-bad-tok");
    let k8s_any_tok = make_k8s_sa_jwt("k8s-any-token");
    k8s.register_token(
        &k8s_valid_tok,
        "system:serviceaccount:dev:runner",
        Some("uid-k8s-1"),
        Some("jj-server"),
    );

    let oidc_validator = OidcValidator::with_cache_timings(
        OidcAuthConfig::new(&oidc.issuer, "jj-server"),
        Duration::from_secs(900),
        Duration::from_millis(80),
    )
    .unwrap();
    let k8s_validator = K8sTokenReviewValidator::with_cache_ttls(
        K8sTokenReviewConfig::new(&k8s.base_url, "jj-server"),
        Duration::from_secs(30),
        Duration::from_millis(120),
    )
    .unwrap();
    let srv = TestGrpcServer::start(ServerAuthLayer::from_validators(
        BearerAuthInterceptor::default(),
        Some(oidc_validator),
        Some(k8s_validator),
    ))
    .await;
    let mut backend = BackendServiceClient::new(srv.channel.clone());

    let now = now_unix_secs();
    let valid_jwt = key1.sign(&json!({
        "iss": oidc.issuer,
        "aud": "jj-server",
        "sub": "system:actor:dev:coder-1",
        "exp": now + 600,
    }));
    let expired_jwt = key1.sign(&json!({
        "iss": oidc.issuer,
        "aud": "jj-server",
        "sub": "system:actor:dev:coder-1",
        "exp": now - 300,
    }));
    let wrong_aud_jwt = key1.sign(&json!({
        "iss": oidc.issuer,
        "aud": "wrong-aud",
        "sub": "system:actor:dev:coder-1",
        "exp": now + 600,
    }));

    // 1. OIDC cold-cache HTTP 503 outage returns UNAVAILABLE (never UNAUTHENTICATED) and omits
    //    verified caller cache headers.
    oidc.set_outage(true);
    let oidc_outage_err = backend
        .read_commit(with_bearer(ReadCommitRequest::default(), &valid_jwt))
        .await
        .unwrap_err();
    assert_eq!(oidc_outage_err.code(), Code::Unavailable);
    assert!(
        oidc_outage_err
            .metadata()
            .get(jj_server_common::CALLER_KEY_HEADER)
            .is_none()
    );
    assert!(
        oidc_outage_err
            .metadata()
            .get(jj_server_common::CALLER_TTL_SECS_HEADER)
            .is_none()
    );

    // Malformed / unsupported-alg JWT still returns UNAUTHENTICATED even during an OIDC outage.
    let b64 = |val: &Value| {
        base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(serde_json::to_vec(val).unwrap())
    };
    let alg_none_jwt = format!(
        "{}.{}.dummysig",
        b64(&json!({"alg": "none", "typ": "JWT"})),
        b64(&json!({"iss": oidc.issuer, "aud": "jj-server", "sub": "alice", "exp": now + 600}))
    );
    assert_eq!(
        backend
            .read_commit(with_bearer(ReadCommitRequest::default(), &alg_none_jwt))
            .await
            .unwrap_err()
            .code(),
        Code::Unauthenticated
    );

    // Recover OIDC and wait for short outage backoff to expire; valid JWT succeeds, while expired
    // and wrong-audience JWTs still return UNAUTHENTICATED.
    oidc.set_outage(false);
    tokio::time::sleep(Duration::from_millis(100)).await;
    let recovered_oidc = backend
        .read_commit(with_bearer(ReadCommitRequest::default(), &valid_jwt))
        .await
        .expect("OIDC JWT should succeed once IDP recovers");
    assert!(
        recovered_oidc
            .metadata()
            .get(jj_server_common::CALLER_KEY_HEADER)
            .is_some()
    );
    for (label, tok) in [("expired", &expired_jwt), ("wrong_aud", &wrong_aud_jwt)] {
        let err = backend
            .read_commit(with_bearer(ReadCommitRequest::default(), tok))
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::Unauthenticated, "{label}");
    }

    // Warm-cache unknown-kid forced refresh hitting HTTP 503 also returns UNAVAILABLE.
    oidc.set_outage(true);
    let unknown_kid_jwt = key2.sign(&json!({
        "iss": oidc.issuer,
        "aud": "jj-server",
        "sub": "system:actor:dev:coder-2",
        "exp": now + 600,
    }));
    let refresh_outage_err = backend
        .read_commit(with_bearer(ReadCommitRequest::default(), &unknown_kid_jwt))
        .await
        .unwrap_err();
    assert_eq!(refresh_outage_err.code(), Code::Unavailable);
    oidc.set_outage(false);

    // 2. K8s TokenReview HTTP 503 outage returns UNAVAILABLE (never UNAUTHENTICATED), omits
    //    verified caller headers, is NEVER negatively cached, and recovers immediately on the
    //    next request once the API server returns HTTP 201.
    k8s.set_outage(true);
    let k8s_outage_err = backend
        .read_commit(with_bearer(ReadCommitRequest::default(), &k8s_valid_tok))
        .await
        .unwrap_err();
    assert_eq!(k8s_outage_err.code(), Code::Unavailable);
    assert!(
        k8s_outage_err
            .metadata()
            .get(jj_server_common::CALLER_KEY_HEADER)
            .is_none()
    );
    assert!(
        k8s_outage_err
            .metadata()
            .get(jj_server_common::CALLER_TTL_SECS_HEADER)
            .is_none()
    );
    assert_eq!(k8s.requests(), 1);

    k8s.set_outage(false);
    let recovered_k8s = backend
        .read_commit(with_bearer(ReadCommitRequest::default(), &k8s_valid_tok))
        .await
        .expect("K8s TokenReview should recover immediately with zero negative-cache delay");
    assert!(
        recovered_k8s
            .metadata()
            .get(jj_server_common::CALLER_KEY_HEADER)
            .is_some()
    );
    assert_eq!(k8s.requests(), 2);

    // 3. Invalid JWT-shaped K8s token returns UNAUTHENTICATED and hits the short-lived negative
    //    cache for repeated requests within TTL, then re-checks after TTL expiry.
    for _ in 0..3 {
        let invalid_err = backend
            .read_commit(with_bearer(ReadCommitRequest::default(), &k8s_bad_tok))
            .await
            .unwrap_err();
        assert_eq!(invalid_err.code(), Code::Unauthenticated);
    }
    assert_eq!(
        k8s.requests(),
        3,
        "repeated invalid K8s tokens within negative TTL must hit negative cache"
    );
    tokio::time::sleep(Duration::from_millis(150)).await;
    let post_ttl_err = backend
        .read_commit(with_bearer(ReadCommitRequest::default(), &k8s_bad_tok))
        .await
        .unwrap_err();
    assert_eq!(post_ttl_err.code(), Code::Unauthenticated);
    assert_eq!(
        k8s.requests(),
        4,
        "expired negative cache entry must trigger a fresh TokenReview request"
    );

    // 4. Connection refused (ECONNREFUSED) to either OIDC or K8s returns UNAVAILABLE (while
    //    non-JWT junk still returns UNAUTHENTICATED locally without contacting the backend).
    let closed_listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let closed_addr = closed_listener.local_addr().unwrap();
    drop(closed_listener);
    let closed_base = format!("http://{closed_addr}");

    let closed_srv = TestGrpcServer::start(
        ServerAuthLayer::new(ServerAuthConfig {
            oidc: Some(OidcAuthConfig::new(&closed_base, "jj-server")),
            k8s_tokenreview: Some(K8sTokenReviewConfig::new(&closed_base, "jj-server")),
            ..Default::default()
        })
        .unwrap(),
    )
    .await;
    let mut closed_backend = BackendServiceClient::new(closed_srv.channel.clone());
    let closed_oidc_jwt = key1.sign(&json!({
        "iss": closed_base,
        "aud": "jj-server",
        "sub": "alice",
        "exp": now + 600,
    }));
    assert_eq!(
        closed_backend
            .read_commit(with_bearer(ReadCommitRequest::default(), &closed_oidc_jwt))
            .await
            .unwrap_err()
            .code(),
        Code::Unavailable
    );
    assert_eq!(
        closed_backend
            .read_commit(with_bearer(ReadCommitRequest::default(), &k8s_any_tok))
            .await
            .unwrap_err()
            .code(),
        Code::Unavailable
    );
    assert_eq!(
        closed_backend
            .read_commit(with_bearer(ReadCommitRequest::default(), "non-jwt-junk"))
            .await
            .unwrap_err()
            .code(),
        Code::Unauthenticated
    );
}

#[tokio::test]
async fn warm_cache_oidc_forced_refresh_outage_cooldown_returns_unavailable_not_unauthenticated() {
    let key1 = TestSigningKey::generate_es256("warm-k1");
    let key2 = TestSigningKey::generate_es256("warm-k2");
    let key3 = TestSigningKey::generate_es256("warm-k3");
    let oidc = MockOidcServer::start(vec![key1.jwk.clone()]).await;

    let oidc_validator = OidcValidator::with_cache_timings(
        OidcAuthConfig::new(&oidc.issuer, "jj-server"),
        Duration::from_secs(900),
        Duration::from_millis(160),
    )
    .unwrap();
    let srv = TestGrpcServer::start(ServerAuthLayer::from_validators(
        BearerAuthInterceptor::default(),
        Some(oidc_validator),
        None,
    ))
    .await;
    let mut backend = BackendServiceClient::new(srv.channel.clone());

    let now = now_unix_secs();
    let jwt_k1 = key1.sign(&json!({
        "iss": oidc.issuer,
        "aud": "jj-server",
        "sub": "system:actor:dev:warm-1",
        "exp": now + 600,
    }));
    let jwt_k2 = key2.sign(&json!({
        "iss": oidc.issuer,
        "aud": "jj-server",
        "sub": "system:actor:dev:warm-2",
        "exp": now + 600,
    }));
    let jwt_k3 = key3.sign(&json!({
        "iss": oidc.issuer,
        "aud": "jj-server",
        "sub": "system:actor:dev:warm-3",
        "exp": now + 600,
    }));

    // Warm the JWKS cache with `key1`.
    backend
        .read_commit(with_bearer(ReadCommitRequest::default(), &jwt_k1))
        .await
        .expect("initial warm-up with key1 should succeed");
    assert_eq!(oidc.jwks_fetches(), 1);
    assert_eq!(oidc.discovery_fetches(), 1);

    // Simulate an IDP outage (HTTP 503 with brief delay) while an unknown `kid` (`key2`) arrives
    // concurrently and repeatedly inside the forced-refresh cooldown window. Every caller must
    // observe `UNAVAILABLE` (never `UNAUTHENTICATED`), and the IDP must be hit only once.
    oidc.set_outage(true);
    oidc.set_jwks_delay(Duration::from_millis(40));

    let mut c1 = BackendServiceClient::new(srv.channel.clone());
    let mut c2 = BackendServiceClient::new(srv.channel.clone());
    let mut c3 = BackendServiceClient::new(srv.channel.clone());
    let (r1, r2, r3) = tokio::join!(
        c1.read_commit(with_bearer(ReadCommitRequest::default(), &jwt_k2)),
        c2.read_commit(with_bearer(ReadCommitRequest::default(), &jwt_k2)),
        c3.read_commit(with_bearer(ReadCommitRequest::default(), &jwt_k2)),
    );
    for (idx, res) in [r1, r2, r3].into_iter().enumerate() {
        let err = res.expect_err("concurrent unknown-kid during outage must fail");
        assert_eq!(
            err.code(),
            Code::Unavailable,
            "concurrent waiter {idx} during forced-refresh outage must receive UNAVAILABLE"
        );
    }
    for seq in 0..3 {
        let err = backend
            .read_commit(with_bearer(ReadCommitRequest::default(), &jwt_k2))
            .await
            .expect_err("cooldown unknown-kid after failed forced refresh must fail");
        assert_eq!(
            err.code(),
            Code::Unavailable,
            "cooldown request {seq} after failed forced refresh must receive UNAVAILABLE"
        );
    }
    assert_eq!(
        oidc.discovery_fetches(),
        2,
        "warm-cache outage cooldown must cap outbound forced-refresh fetches to 1"
    );
    // Tokens signed by the already-cached `key1` continue succeeding throughout the outage.
    backend
        .read_commit(with_bearer(ReadCommitRequest::default(), &jwt_k1))
        .await
        .expect("cached key1 must continue verifying during IDP outage");

    // Recover IDP with `[key1, key2]` and wait for the cooldown to expire: `key2` triggers a
    // healthy forced refresh and succeeds.
    oidc.set_outage(false);
    oidc.set_jwks_delay(Duration::ZERO);
    oidc.set_keys(vec![key1.jwk.clone(), key2.jwk.clone()]);
    tokio::time::sleep(Duration::from_millis(190)).await;

    backend
        .read_commit(with_bearer(ReadCommitRequest::default(), &jwt_k2))
        .await
        .expect("key2 should succeed after outage clears and cooldown elapses");
    assert_eq!(oidc.discovery_fetches(), 3);
    assert_eq!(oidc.jwks_fetches(), 2);

    // Inside the cooldown window of that *healthy* forced refresh, genuinely unknown `key3`
    // tokens must return `UNAUTHENTICATED` (not `UNAVAILABLE`) without hitting the IDP again.
    for seq in 0..3 {
        let err = backend
            .read_commit(with_bearer(ReadCommitRequest::default(), &jwt_k3))
            .await
            .expect_err("unknown kid after healthy forced refresh must fail");
        assert_eq!(
            err.code(),
            Code::Unauthenticated,
            "cooldown request {seq} after healthy forced refresh must receive UNAUTHENTICATED"
        );
    }
    assert_eq!(oidc.discovery_fetches(), 3);
    assert_eq!(oidc.jwks_fetches(), 2);
}

#[tokio::test]
async fn grpc_k8s_tokenreview_prefilter_survives_320_distinct_junk_tokens_without_unavailable() {
    let k8s = MockK8sServer::start(None).await;
    k8s.set_delay(Duration::from_millis(50));
    let valid_sa_jwt = make_k8s_sa_jwt("valid-grpc-sa");
    k8s.register_token(
        &valid_sa_jwt,
        "system:serviceaccount:prod:jj-runner",
        Some("sa-uid-prod-1"),
        Some("jj-server"),
    );

    let srv = TestGrpcServer::start(
        ServerAuthLayer::new(ServerAuthConfig {
            k8s_tokenreview: Some(K8sTokenReviewConfig::new(&k8s.base_url, "jj-server")),
            ..Default::default()
        })
        .unwrap(),
    )
    .await;

    let mut junk_tasks = Vec::with_capacity(320);
    for i in 0..320usize {
        let mut client = BackendServiceClient::new(srv.channel.clone());
        let tok = format!("distinct-junk-token-{i}");
        junk_tasks.push(tokio::spawn(async move {
            client
                .read_commit(with_bearer(ReadCommitRequest::default(), &tok))
                .await
        }));
    }
    let valid_task = tokio::spawn({
        let mut client = BackendServiceClient::new(srv.channel.clone());
        let tok = valid_sa_jwt.clone();
        async move {
            client
                .read_commit(with_bearer(ReadCommitRequest::default(), &tok))
                .await
        }
    });

    for (idx, task) in junk_tasks.into_iter().enumerate() {
        let err = task
            .await
            .unwrap()
            .expect_err("junk token must be rejected");
        assert_eq!(
            err.code(),
            Code::Unauthenticated,
            "junk token {idx} must return UNAUTHENTICATED (not UNAVAILABLE)"
        );
    }

    valid_task
        .await
        .unwrap()
        .expect("valid ServiceAccount JWT must succeed without UNAVAILABLE under 320-junk flood");
    assert_eq!(
        k8s.requests(),
        1,
        "only the 1 valid ServiceAccount JWT may hit the Kubernetes TokenReview API"
    );
}

#[tokio::test]
async fn batch_write_enforces_worker_for_actor_and_actor_repo_suffix() {
    use jj_server::backend::JjServerBackendService;
    use jj_server::metrics::ServerMetrics;
    use jj_server::store::CompositeStore;
    use jj_server_common::backend::{
        BatchPublishOperation, BatchWriteRequest, WriteFileItem, WriteFilesRequest,
    };
    use jj_server_common::op_store::{Operation, OperationMetadata, View};

    let key = TestSigningKey::generate_rs256("rsa-batch");
    let oidc = MockOidcServer::start(vec![key.jwk.clone()]).await;
    let mut oidc_cfg = OidcAuthConfig::new(&oidc.issuer, "jj-server");
    oidc_cfg.enforce_actor_repo_suffix = true;
    let auth_layer = ServerAuthLayer::new(ServerAuthConfig {
        oidc: Some(oidc_cfg),
        ..Default::default()
    })
    .unwrap();

    let store = Arc::new(CompositeStore::in_memory());
    store
        .register_repo_in_project("other_ns_bob", Some("proj-auth"), None)
        .await
        .unwrap();
    let backend_svc = JjServerBackendService::with_metrics(store.clone(), ServerMetrics::new())
        .with_actor_repo_suffix_enforcement(true);

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let incoming = tokio_stream::wrappers::TcpListenerStream::new(listener);
    let _server = tokio::spawn(
        tonic::transport::Server::builder()
            .layer(auth_layer)
            .add_service(BackendServiceServer::new(backend_svc))
            .serve_with_incoming(incoming),
    );
    let channel = tonic::transport::Endpoint::from_shared(format!("http://{addr}"))
        .unwrap()
        .connect()
        .await
        .unwrap();
    let mut client = BackendServiceClient::new(channel);

    // 1. worker-for-actor token is denied on both WriteFiles and BatchWrite.
    let worker_jwt = key.sign(&json!({
        "iss": oidc.issuer,
        "sub": "system:actor:ns1:alice",
        "aud": "jj-server",
        "exp": now_unix_secs() + 300,
        "worker-for-actor": true,
        "actor.ate.dev": {
            "atespace": "ns1",
            "actorName": "alice",
            "actorUID": "uid-alice"
        }
    }));
    let wf_err = client
        .write_files(with_bearer(
            WriteFilesRequest {
                project_id: "proj-auth".to_string(),
                files: vec![WriteFileItem {
                    content: b"denied".to_vec(),
                    path: "a.txt".to_string(),
                    expected_file_id: None,
                }],
            },
            &worker_jwt,
        ))
        .await
        .unwrap_err();
    assert_eq!(wf_err.code(), Code::PermissionDenied);

    let bw_worker_err = client
        .batch_write(with_bearer(
            BatchWriteRequest {
                project_id: "proj-auth".to_string(),
                files: vec![WriteFileItem {
                    content: b"denied".to_vec(),
                    path: "a.txt".to_string(),
                    expected_file_id: None,
                }],
                symlinks: Vec::new(),
                trees: Vec::new(),
                commits: Vec::new(),
                publish: None,
            },
            &worker_jwt,
        ))
        .await
        .unwrap_err();
    assert_eq!(bw_worker_err.code(), Code::PermissionDenied);

    // 2. OIDC actor targeting a disallowed repo_id in BatchWrite.publish is denied before
    //    persisting any staged files.
    let actor_jwt = key.sign(&json!({
        "iss": oidc.issuer,
        "sub": "system:actor:ns1:alice",
        "aud": "jj-server",
        "exp": now_unix_secs() + 300,
        "actor.ate.dev": {
            "atespace": "ns1",
            "actorName": "alice",
            "actorUID": "uid-alice"
        }
    }));
    let probe_bytes = b"must-not-persist".to_vec();
    let probe_id = jj_server::hash_utils::try_compute_git_blob_hash(&probe_bytes).unwrap();
    let suffix_err = client
        .batch_write(with_bearer(
            BatchWriteRequest {
                project_id: "proj-auth".to_string(),
                files: vec![WriteFileItem {
                    content: probe_bytes,
                    path: "probe.txt".to_string(),
                    expected_file_id: Some(probe_id.clone()),
                }],
                symlinks: Vec::new(),
                trees: Vec::new(),
                commits: Vec::new(),
                publish: Some(BatchPublishOperation {
                    repo_id: "other_ns_bob".to_string(),
                    view: Some(View {
                        head_ids: vec![jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec()],
                        wc_commit_ids: Default::default(),
                        local_bookmarks: Default::default(),
                        remote_bookmarks: Default::default(),
                    }),
                    operation: Some(Operation {
                        view_id: Vec::new(),
                        parents: vec![jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec()],
                        metadata: Some(OperationMetadata::default()),
                        commit_predecessors: Vec::new(),
                        commit_predecessors_set: true,
                    }),
                    old_op_head_ids: vec![jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec()],
                }),
            },
            &actor_jwt,
        ))
        .await
        .unwrap_err();
    assert_eq!(suffix_err.code(), Code::PermissionDenied);
    assert!(
        store
            .get_file_range("proj-auth", &probe_id, 0, None)
            .await
            .is_err(),
        "actor repo-suffix denial must abort BatchWrite before persisting staged files"
    );
}
