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

use base64::Engine as _;
use jsonwebtoken::Algorithm;
use jsonwebtoken::jwk::{Jwk, JwkSet};
use tonic::{Code, Request, service::Interceptor as _};

use super::bearer::{MAX_TOKEN_FILE_BYTES, ScrubbedToken};
use super::oidc::{
    MAX_CANDIDATE_KEYS, OidcDiscoveryDocument, parse_worker_for_actor, validate_discovery_document,
};
use super::tokenreview::{
    extract_jwt_exp, has_compact_jwt_shape, normalize_allowed_service_account,
};
use super::*;

fn make_test_k8s_sa_jwt(label: &str) -> String {
    let b64 = |val: &serde_json::Value| {
        base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(serde_json::to_vec(val).unwrap())
    };
    let header = b64(&serde_json::json!({"alg": "RS256", "kid": "k8s-test-key"}));
    let payload = b64(&serde_json::json!({
        "iss": "https://kubernetes.default.svc.cluster.local",
        "aud": ["jj-server"],
        "sub": format!("system:serviceaccount:ns:{label}"),
        "jti": label,
    }));
    let sig = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .encode(format!("k8s-sig-{label}").as_bytes());
    format!("{header}.{payload}.{sig}")
}

struct TempTokenFile(std::path::PathBuf);
impl TempTokenFile {
    fn new(contents: &str) -> Self {
        let path = std::env::temp_dir().join(format!(
            "jj-server-auth-test-{}-{}.txt",
            std::process::id(),
            uuid::Uuid::new_v4()
        ));
        std::fs::write(&path, contents).unwrap();
        Self(path)
    }
}
impl Drop for TempTokenFile {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

#[test]
fn disabled_interceptor_allows_unauthenticated_requests() {
    let mut auth = BearerAuthInterceptor::from_tokens(Vec::<String>::new());
    assert!(!auth.is_enabled());
    assert!(auth.call(Request::new(())).is_ok());
}

#[test]
fn enabled_interceptor_enforces_tokens_and_supports_rotation() {
    let mut auth = BearerAuthInterceptor::from_tokens([" token-v1 ", "token-v2"]);
    assert!(auth.is_enabled());

    let err = auth.call(Request::new(())).unwrap_err();
    assert_eq!(err.code(), Code::Unauthenticated);

    let mut wrong = Request::new(());
    wrong
        .metadata_mut()
        .insert("authorization", "Bearer wrong-secret".parse().unwrap());
    assert_eq!(auth.call(wrong).unwrap_err().code(), Code::Unauthenticated);

    for valid_token in ["token-v1", "token-v2"] {
        let mut ok_req = Request::new(());
        ok_req.metadata_mut().insert(
            "authorization",
            format!("Bearer {valid_token}").parse().unwrap(),
        );
        assert!(auth.call(ok_req).is_ok());
    }
}

#[test]
fn bearer_scheme_is_case_insensitive_and_rejects_internal_spaces_and_hashes() {
    let mut auth = BearerAuthInterceptor::from_tokens(["secret-token"]);
    for header in [
        "Bearer secret-token",
        "bearer secret-token",
        "BEARER  secret-token",
    ] {
        let mut req = Request::new(());
        req.metadata_mut()
            .insert("authorization", header.parse().unwrap());
        assert!(auth.call(req).is_ok(), "{header}");
    }
    for header in [
        "Basic secret-token",
        "Bearersecret-token",
        "Bearer ",
        "Bearer secret token",
        "Bearer secret#token",
    ] {
        let mut req = Request::new(());
        req.metadata_mut()
            .insert("authorization", header.parse().unwrap());
        assert_eq!(
            auth.call(req).unwrap_err().code(),
            Code::Unauthenticated,
            "{header}"
        );
    }
}

#[test]
fn try_from_tokens_rejects_whitespace_hashes_and_oversized_tokens_without_leaking() {
    assert!(
        !BearerAuthInterceptor::try_from_tokens(["", " ", "\u{feff} , "])
            .unwrap()
            .is_enabled()
    );
    assert!(
        BearerAuthInterceptor::try_from_tokens(["\u{feff}clean-token"])
            .unwrap()
            .is_enabled()
    );

    let oversized = "x".repeat(MAX_BEARER_TOKEN_BYTES + 1);
    for bad in [
        "Bearer leak-me-123",
        "leak-me-123 extra",
        "leak-me-123\t1",
        "K#leak-me-123",
        oversized.as_str(),
    ] {
        let err = BearerAuthInterceptor::try_from_tokens([bad]).unwrap_err();
        assert!(!err.contains("leak-me-123"), "error leaked secret: {err}");
    }

    let auth = BearerAuthInterceptor::from_tokens(["super-secret-value"]);
    let debug = format!("{auth:?}");
    assert!(!debug.contains("super-secret-value"), "{debug}");
    assert!(debug.contains("token_count: 1"), "{debug}");
}

#[test]
fn duplicate_authorization_headers_are_rejected() {
    let mut auth = BearerAuthInterceptor::from_tokens(["secret-token"]);
    let mut req = Request::new(());
    req.metadata_mut()
        .append("authorization", "Bearer secret-token".parse().unwrap());
    req.metadata_mut()
        .append("authorization", "Bearer wrong-token".parse().unwrap());
    assert_eq!(auth.call(req).unwrap_err().code(), Code::Unauthenticated);
}

#[test]
fn bind_auth_policy_validates_brackets_and_requires_auth_on_non_loopback() {
    for loopback in ["127.0.0.1", "127.0.1.1", "::1", "[::1]", "localhost"] {
        assert!(is_loopback_host(loopback), "{loopback}");
        assert!(enforce_bind_auth_policy(loopback, false, false).is_ok());
    }
    for invalid_bracket in ["[127.0.0.1]", "[localhost]", "[::1", "::1]", ""] {
        assert!(!is_loopback_host(invalid_bracket), "{invalid_bracket}");
        assert!(enforce_bind_auth_policy(invalid_bracket, true, true).is_err());
    }
    for remote in ["0.0.0.0", "::", "[::]", "10.0.0.5", "my-server.internal"] {
        assert!(!is_loopback_host(remote), "{remote}");
        let err = enforce_bind_auth_policy(remote, false, false).unwrap_err();
        for expected in [
            "--auth-token-file",
            "JJ_SERVER_AUTH_TOKEN_FILE",
            "--auth-token",
            "JJ_SERVER_AUTH_TOKEN",
            "--allow-unauthenticated",
            "JJ_SERVER_ALLOW_UNAUTHENTICATED=true",
        ] {
            assert!(err.contains(expected), "missing {expected:?} in: {err}");
        }
        assert!(enforce_bind_auth_policy(remote, true, false).is_ok());
        assert!(enforce_bind_auth_policy(remote, false, true).is_ok());
    }
}

#[test]
fn load_tokens_from_file_strips_spaced_comments_and_rejects_embedded_hash_secrets() {
    let valid = TempTokenFile::new(
        "\u{feff}# rotation file\n  tok-a , # inline comment after comma\n tok-b , tok-c # trailing\n",
    );
    let parsed = load_tokens_from_file(&valid.0).unwrap();
    assert_eq!(parsed, vec!["tok-a", "tok-b", "tok-c"]);

    // Embedded `#` inside a secret must fail closed rather than silently truncating to `"K"`.
    let embedded_hash = TempTokenFile::new("K#secret-remainder-xyz\n");
    let hash_err = load_tokens_from_file(&embedded_hash.0).unwrap_err();
    assert!(!hash_err.contains("secret-remainder-xyz"), "{hash_err}");

    let empty = TempTokenFile::new("  # comment only \n  , # inline only \n");
    assert!(load_tokens_from_file(&empty.0).is_err());

    let spaced = TempTokenFile::new("tok-first-ok\ntok-with space\n");
    let err = load_tokens_from_file(&spaced.0).unwrap_err();
    assert!(!err.contains("tok-first-ok") && !err.contains("tok-with"));

    let oversized_content = "a".repeat((MAX_TOKEN_FILE_BYTES as usize) + 1);
    let oversized = TempTokenFile::new(&oversized_content);
    let size_err = load_tokens_from_file(&oversized.0).unwrap_err();
    assert!(size_err.contains("exceeds maximum size"), "{size_err}");

    let mut tokens = vec!["secret-1".to_string(), "secret-2".to_string()];
    scrub_tokens(&mut tokens);
    assert!(tokens.is_empty());
}

#[test]
fn grpc_path_classification_allows_only_known_read_only_and_health_paths() {
    assert!(is_health_check_path("/grpc.health.v1.Health/Check"));
    assert!(is_health_check_path("/grpc.health.v1.Health/Watch"));
    assert!(!is_health_check_path("/grpc.health.v1.Health/"));
    assert!(!is_health_check_path("/grpc.health.v1.Health/Check/extra"));
    assert!(!is_health_check_path(
        "/jj_server.backend.BackendService/ReadCommit"
    ));

    for read_only in [
        "/jj_server.backend.BackendService/ReadCommit",
        "/jj_server.backend.BackendService/ReadTree",
        "/jj_server.backend.BackendService/ReadFile",
        "/jj_server.backend.BackendService/ReadSymlink",
        "/jj_server.backend.BackendService/ListCommits",
        "/jj_server.backend.BackendService/ResolveCommitPrefix",
        "/jj_server.backend.BackendService/ResolveChangePrefix",
        "/jj_server.op_store.OpStoreService/ReadOperation",
        "/jj_server.op_store.OpStoreService/ReadView",
        "/jj_server.op_store.OpStoreService/GetOpHeads",
        "/jj_server.op_store.OpStoreService/ResolveOperationPrefix",
        "/jj_server.workspace.WorkspaceService/GetWorkspace",
        "/jj_server.workspace.WorkspaceService/ListWorkspaces",
        "/jj_server.workspace.WorkspaceService/CheckWorkingCopyChanges",
        "/jj_server.v1.Workspaces/Query",
        "/jj_server.v1.Workspaces/Checkout",
        "/jj_server.v1.Admin/GetStats",
    ] {
        assert!(
            is_read_only_grpc_path(read_only),
            "expected read-only: {read_only}"
        );
    }

    for mutating_or_unknown in [
        "/jj_server.backend.BackendService/RegisterProject",
        "/jj_server.backend.BackendService/RegisterRepository",
        "/jj_server.backend.BackendService/DeleteRepository",
        "/jj_server.backend.BackendService/WriteCommit",
        "/jj_server.backend.BackendService/WriteTree",
        "/jj_server.backend.BackendService/WriteFile",
        "/jj_server.backend.BackendService/WriteFileStream",
        "/jj_server.backend.BackendService/WriteSymlink",
        "/jj_server.op_store.OpStoreService/WriteOperation",
        "/jj_server.op_store.OpStoreService/WriteView",
        "/jj_server.op_store.OpStoreService/UpdateOpHeads",
        "/jj_server.op_store.OpStoreService/ReconcileOpHeads",
        "/jj_server.op_store.OpStoreService/PublishOperation",
        "/jj_server.workspace.WorkspaceService/UpdateWorkspace",
        "/jj_server.workspace.WorkspaceService/DeleteWorkspace",
        "/jj_server.v1.Workspaces/OpenWorkspace",
        "/jj_server.v1.Workspaces/WriteChanges",
        "/jj_server.v1.Workspaces/RunActions",
        "/jj_server.v1.Workspaces/CloseWorkspace",
        "/jj_server.v1.Admin/RegisterProject",
        "/jj_server.v1.Admin/DeleteRepository",
        "/jj_server.v1.Admin/MirrorTree",
        "/jj_server.backend.BackendService/Read",
        "/jj_server.backend.BackendService/ReadCommit/extra",
        "/unknown.Service/ReadCommit",
        "/grpc.health.v1.Health/Check",
        "jj_server.backend.BackendService/ReadCommit",
    ] {
        assert!(
            !is_read_only_grpc_path(mutating_or_unknown),
            "expected non-read-only: {mutating_or_unknown}"
        );
    }
}

#[test]
fn worker_for_actor_claim_parsing_covers_all_json_shapes() {
    assert!(!parse_worker_for_actor(None));
    assert!(!parse_worker_for_actor(Some(&serde_json::Value::Null)));
    assert!(!parse_worker_for_actor(Some(&serde_json::json!(false))));
    assert!(!parse_worker_for_actor(Some(&serde_json::json!(""))));
    assert!(!parse_worker_for_actor(Some(&serde_json::json!("   "))));

    assert!(parse_worker_for_actor(Some(&serde_json::json!(true))));
    assert!(parse_worker_for_actor(Some(&serde_json::json!("worker-1"))));
    assert!(parse_worker_for_actor(Some(&serde_json::json!({}))));
    assert!(parse_worker_for_actor(Some(&serde_json::json!({
        "workerId": "w-123"
    }))));
    assert!(parse_worker_for_actor(Some(&serde_json::json!([]))));
    assert!(parse_worker_for_actor(Some(&serde_json::json!(["w"]))));
    assert!(parse_worker_for_actor(Some(&serde_json::json!(0))));
    assert!(parse_worker_for_actor(Some(&serde_json::json!(1))));
}

#[test]
fn oidc_and_k8s_config_validation_and_url_normalization() {
    assert!(
        OidcValidator::new(OidcAuthConfig::new("http://idp.example.com", "jj-server")).is_err()
    );
    assert!(
        OidcValidator::new(OidcAuthConfig::new(
            "https://user:pw@idp.example.com",
            "jj-server"
        ))
        .is_err()
    );
    assert!(OidcValidator::new(OidcAuthConfig::new("https://idp.example.com", "  ")).is_err());
    assert!(OidcValidator::new(OidcAuthConfig::new("http://127.0.0.1:8081", "jj-server")).is_ok());
    assert!(
        OidcValidator::new(OidcAuthConfig::new(
            "https://idp.ate-system.svc",
            "jj-server"
        ))
        .is_ok()
    );

    let k8s_base = K8sTokenReviewValidator::new(K8sTokenReviewConfig::new(
        "https://kubernetes.default.svc/",
        "jj-server",
    ))
    .unwrap();
    assert_eq!(
        k8s_base.endpoint_url(),
        "https://kubernetes.default.svc/apis/authentication.k8s.io/v1/tokenreviews"
    );
    let k8s_full = K8sTokenReviewValidator::new(K8sTokenReviewConfig::new(
        "http://127.0.0.1:9443/apis/authentication.k8s.io/v1/tokenreviews",
        "jj-server",
    ))
    .unwrap();
    assert_eq!(
        k8s_full.endpoint_url(),
        "http://127.0.0.1:9443/apis/authentication.k8s.io/v1/tokenreviews"
    );
    assert!(
        K8sTokenReviewValidator::new(K8sTokenReviewConfig::new(
            "http://10.0.0.1:6443",
            "jj-server"
        ))
        .is_err()
    );

    for bad_aud in [
        "",
        "  ",
        "jj-server
",
        "jj	server",
    ] {
        assert!(
            K8sTokenReviewValidator::new(K8sTokenReviewConfig::new(
                "https://kubernetes.default.svc",
                bad_aud,
            ))
            .is_err(),
            "K8s TokenReview audience {bad_aud:?} must be rejected"
        );
    }

    let bad_ca = TempTokenFile::new("not a valid PEM certificate");
    let mut bad_ca_cfg = OidcAuthConfig::new("https://idp.example.com", "jj-server");
    bad_ca_cfg.ca_cert = Some(bad_ca.0.clone());
    assert!(OidcValidator::new(bad_ca_cfg).is_err());

    let empty_sa = TempTokenFile::new("   \n");
    let mut bad_sa_cfg = K8sTokenReviewConfig::new("https://kubernetes.default.svc", "jj-server");
    bad_sa_cfg.sa_token_file = Some(empty_sa.0.clone());
    assert!(K8sTokenReviewValidator::new(bad_sa_cfg).is_err());

    let mut cfg = ServerAuthConfig::default();
    assert!(!cfg.is_enabled());
    cfg.oidc = Some(OidcAuthConfig::new("https://idp.example.com", "jj-server"));
    assert!(cfg.is_enabled());
    cfg.oidc = None;
    cfg.k8s_tokenreview = Some(K8sTokenReviewConfig::new(
        "https://kubernetes.default.svc",
        "jj-server",
    ));
    assert!(cfg.is_enabled());
}

#[test]
fn enforce_actor_repo_suffix_handles_boundaries_and_caller_kinds() {
    let actor = CallerIdentity {
        subject: "actor-sub-1".to_string(),
        actor_uid: Some("uid-1".to_string()),
        actor_name: Some("coder-1".to_string()),
        atespace: Some("demo".to_string()),
        is_worker_for_actor: false,
        kind: CallerKind::OidcActor,
    };
    assert!(enforce_actor_repo_suffix(Some(&actor), true, "a1b2c3d4_demo_coder-1").is_ok());
    assert!(enforce_actor_repo_suffix(Some(&actor), false, "other-repo").is_ok());

    for disallowed in [
        "other-repo",
        "coder-1",
        "demo_coder-1",
        "demo-coder-1",
        "a1b2c3d4-demo-coder-1",
        "a1b2c3d4.demo.coder-1",
        "a1b2c3d4.demo_coder-1",
        "a1b2c3d4-demo_coder-1",
        "a1b2c3d4_demo-coder-1",
        "a1b2c3d4_demo.coder-1",
        "a1b2c3d4.demo_demo_coder-1",
        "a1b2-c3d4_demo_coder-1",
        "a1b2c3d4_extra_demo_coder-1",
        "a1b2c3d4_coder-1",
        "a1b2c3d4_demo_coder-2",
        "a1b2c3d4_other_coder-1",
        "evildemo_coder-1",
        "evilcoder-1",
        "_demo_coder-1",
        "a1b2c3d4__demo_coder-1",
        "a1b2c3d4_demo__coder-1",
        "",
    ] {
        assert_eq!(
            enforce_actor_repo_suffix(Some(&actor), true, disallowed)
                .unwrap_err()
                .code(),
            Code::PermissionDenied,
            "expected PERMISSION_DENIED for {disallowed:?}"
        );
    }

    // Hyphenated atespace + hyphenated actorName succeeds only with `<alnum>_<atespace>_<actorName>`.
    let prod_actor = CallerIdentity {
        subject: "actor-prod".to_string(),
        actor_uid: Some("uid-prod".to_string()),
        actor_name: Some("coder-1".to_string()),
        atespace: Some("prod-space".to_string()),
        is_worker_for_actor: false,
        kind: CallerKind::OidcActor,
    };
    assert!(
        enforce_actor_repo_suffix(Some(&prod_actor), true, "1234abcd_prod-space_coder-1").is_ok()
    );
    for disallowed in [
        "prod-space_coder-1",
        "prod-space-coder-1",
        "1234abcd-prod-space-coder-1",
        "1234abcd_other-space_coder-1",
    ] {
        assert_eq!(
            enforce_actor_repo_suffix(Some(&prod_actor), true, disallowed)
                .unwrap_err()
                .code(),
            Code::PermissionDenied,
            "expected PERMISSION_DENIED for prod_actor on {disallowed:?}"
        );
    }

    // Victim (atespace="demo", actorName="coder-1") vs attacker
    // (atespace="coder", actorName="1").
    let attacker_coder_1 = CallerIdentity {
        atespace: Some("coder".to_string()),
        actor_name: Some("1".to_string()),
        ..actor.clone()
    };
    for repo in [
        "a1b2c3d4_demo_coder-1",
        "demo_coder-1",
        "demo-coder-1",
        "a1b2c3d4-demo-coder-1",
    ] {
        assert_eq!(
            enforce_actor_repo_suffix(Some(&attacker_coder_1), true, repo)
                .unwrap_err()
                .code(),
            Code::PermissionDenied,
            "collision 1 must be denied on {repo:?}"
        );
    }

    // Victim (atespace="prod-space", actorName="coder-1") vs attacker
    // (atespace="space", actorName="coder-1").
    let attacker_space_coder = CallerIdentity {
        atespace: Some("space".to_string()),
        actor_name: Some("coder-1".to_string()),
        ..actor.clone()
    };
    for repo in [
        "1234abcd_prod-space_coder-1",
        "prod-space_coder-1",
        "prod-space-coder-1",
        "1234abcd-prod-space-coder-1",
    ] {
        assert_eq!(
            enforce_actor_repo_suffix(Some(&attacker_space_coder), true, repo)
                .unwrap_err()
                .code(),
            Code::PermissionDenied,
            "collision 2 must be denied on {repo:?}"
        );
    }

    // Victim (atespace="demo", actorName="coder-1") vs attacker with missing or
    // blank `atespace` must always fail closed.
    for missing_space in [None, Some("   ".to_string())] {
        let unscoped_attacker = CallerIdentity {
            atespace: missing_space,
            ..actor.clone()
        };
        for repo in [
            "a1b2c3d4_demo_coder-1",
            "demo_coder-1",
            "a1b2c3d4_coder-1",
            "1234abcd-coder-1",
            "coder-1",
        ] {
            assert_eq!(
                enforce_actor_repo_suffix(Some(&unscoped_attacker), true, repo)
                    .unwrap_err()
                    .code(),
                Code::PermissionDenied,
                "collision 3 (missing atespace) must be denied on {repo:?}"
            );
        }
    }

    // Victim (atespace="prod", actorName="space-coder") vs attacker
    // (atespace="prod-space", actorName="coder"), and vice versa.
    let prod_space_coder_actor = CallerIdentity {
        atespace: Some("prod".to_string()),
        actor_name: Some("space-coder".to_string()),
        ..actor.clone()
    };
    let prod_space_and_coder_actor = CallerIdentity {
        atespace: Some("prod-space".to_string()),
        actor_name: Some("coder".to_string()),
        ..actor.clone()
    };
    assert!(
        enforce_actor_repo_suffix(
            Some(&prod_space_coder_actor),
            true,
            "a1b2c3d4_prod_space-coder"
        )
        .is_ok()
    );
    assert!(
        enforce_actor_repo_suffix(
            Some(&prod_space_and_coder_actor),
            true,
            "a1b2c3d4_prod-space_coder"
        )
        .is_ok()
    );
    assert_eq!(
        enforce_actor_repo_suffix(
            Some(&prod_space_and_coder_actor),
            true,
            "a1b2c3d4_prod_space-coder"
        )
        .unwrap_err()
        .code(),
        Code::PermissionDenied
    );
    assert_eq!(
        enforce_actor_repo_suffix(
            Some(&prod_space_coder_actor),
            true,
            "a1b2c3d4_prod-space_coder"
        )
        .unwrap_err()
        .code(),
        Code::PermissionDenied
    );

    // Mixed delimiters and claims containing '_' fail closed.
    for mixed in [
        "a1b2c3d4.demo_coder-1",
        "a1b2c3d4-demo_coder-1",
        "a1b2c3d4_demo.coder-1",
        "a1b2c3d4_demo-coder-1",
    ] {
        assert_eq!(
            enforce_actor_repo_suffix(Some(&actor), true, mixed)
                .unwrap_err()
                .code(),
            Code::PermissionDenied,
            "collision 5 (mixed delimiter) must be denied on {mixed:?}"
        );
    }
    let underscore_atespace = CallerIdentity {
        atespace: Some("prod_space".to_string()),
        actor_name: Some("coder".to_string()),
        ..actor.clone()
    };
    assert_eq!(
        enforce_actor_repo_suffix(
            Some(&underscore_atespace),
            true,
            "a1b2c3d4_prod_space_coder"
        )
        .unwrap_err()
        .code(),
        Code::PermissionDenied
    );
    let underscore_actor_name = CallerIdentity {
        atespace: Some("prod".to_string()),
        actor_name: Some("space_coder".to_string()),
        ..actor.clone()
    };
    assert_eq!(
        enforce_actor_repo_suffix(
            Some(&underscore_actor_name),
            true,
            "a1b2c3d4_prod_space_coder"
        )
        .unwrap_err()
        .code(),
        Code::PermissionDenied
    );

    // Same actorName in different atespaces (`space-a` vs `space-b`) cannot cross-write.
    let space_a_actor = CallerIdentity {
        actor_name: Some("coder-1".to_string()),
        atespace: Some("space-a".to_string()),
        ..actor.clone()
    };
    let space_b_actor = CallerIdentity {
        actor_name: Some("coder-1".to_string()),
        atespace: Some("space-b".to_string()),
        ..actor.clone()
    };
    assert!(
        enforce_actor_repo_suffix(Some(&space_a_actor), true, "1234abcd_space-a_coder-1").is_ok()
    );
    assert_eq!(
        enforce_actor_repo_suffix(Some(&space_a_actor), true, "1234abcd_space-b_coder-1")
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );
    assert_eq!(
        enforce_actor_repo_suffix(Some(&space_b_actor), true, "1234abcd_space-a_coder-1")
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );

    let missing_name_actor = CallerIdentity {
        actor_name: None,
        ..actor.clone()
    };
    assert_eq!(
        enforce_actor_repo_suffix(Some(&missing_name_actor), true, "a1b2c3d4_demo_coder-1")
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );

    for kind in [
        CallerKind::StaticToken,
        CallerKind::OidcUser,
        CallerKind::K8sServiceAccount,
    ] {
        let caller = CallerIdentity {
            subject: "other".to_string(),
            actor_uid: None,
            actor_name: None,
            atespace: None,
            is_worker_for_actor: false,
            kind,
        };
        assert!(enforce_actor_repo_suffix(Some(&caller), true, "any-repo").is_ok());
    }
    assert!(enforce_actor_repo_suffix(None, true, "any-repo").is_ok());
}

#[test]
fn scrubbed_token_exposes_value_and_redacts_debug() {
    let token = ScrubbedToken::new("super-secret-jwt".to_string());
    assert_eq!(token.as_str(), "super-secret-jwt");
    let debug = format!("{token:?}");
    assert!(!debug.contains("super-secret-jwt"), "{debug}");
    assert!(debug.contains("redacted"), "{debug}");
    drop(token);
}

#[test]
fn unverified_issuer_matches_ignores_header_algorithm() {
    let validator =
        OidcValidator::new(OidcAuthConfig::new("https://idp.example.com", "jj-server")).unwrap();
    let b64 = |val: &serde_json::Value| {
        base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(serde_json::to_vec(val).unwrap())
    };
    let matching_payload = b64(&serde_json::json!({
        "iss": "https://idp.example.com",
        "sub": "actor-1"
    }));
    let other_payload = b64(&serde_json::json!({
        "iss": "https://other.example.com",
        "sub": "actor-1"
    }));

    let es512_tok = format!(
        "{}.{}.dummysig",
        b64(&serde_json::json!({"alg": "ES512", "typ": "JWT"})),
        matching_payload
    );
    let alg_none_sig_tok = format!(
        "{}.{}.dummysig",
        b64(&serde_json::json!({"alg": "none", "typ": "JWT"})),
        matching_payload
    );
    let alg_none_empty_sig_tok = format!(
        "{}.{}.",
        b64(&serde_json::json!({"alg": "none", "typ": "JWT"})),
        matching_payload
    );
    let other_iss_tok = format!(
        "{}.{}.dummysig",
        b64(&serde_json::json!({"alg": "ES512", "typ": "JWT"})),
        other_payload
    );

    let padded_matching_payload = base64::engine::general_purpose::URL_SAFE.encode(
        serde_json::to_vec(&serde_json::json!({
            "iss": "https://idp.example.com",
            "sub": "actor-1"
        }))
        .unwrap(),
    );
    assert!(
        padded_matching_payload.ends_with('='),
        "test fixture must include trailing '=' padding"
    );
    let padded_matching_tok = format!(
        "{}.{}.dummysig",
        b64(&serde_json::json!({"alg": "RS256", "typ": "JWT"})),
        padded_matching_payload
    );
    let padded_other_payload = base64::engine::general_purpose::URL_SAFE.encode(
        serde_json::to_vec(&serde_json::json!({
            "iss": "https://other.example.com",
            "sub": "actor-12"
        }))
        .unwrap(),
    );
    assert!(
        padded_other_payload.ends_with('='),
        "other-issuer test fixture must include trailing '=' padding"
    );
    let padded_other_tok = format!(
        "{}.{}.dummysig",
        b64(&serde_json::json!({"alg": "RS256", "typ": "JWT"})),
        padded_other_payload
    );

    assert!(validator.unverified_issuer_matches(&es512_tok));
    assert!(validator.unverified_issuer_matches(&alg_none_sig_tok));
    assert!(validator.unverified_issuer_matches(&alg_none_empty_sig_tok));
    assert!(validator.unverified_issuer_matches(&padded_matching_tok));
    assert!(!validator.unverified_issuer_matches(&other_iss_tok));
    assert!(!validator.unverified_issuer_matches(&padded_other_tok));
    assert!(!validator.unverified_issuer_matches("hdr.===.sig"));
    assert!(!validator.unverified_issuer_matches(&format!(".{matching_payload}.sig")));
    assert!(!validator.unverified_issuer_matches(&format!("hdr.{matching_payload}")));
    assert!(!validator.unverified_issuer_matches(&format!("hdr.{matching_payload}.sig.extra")));
}

#[test]
fn find_candidate_keys_skips_malformed_jwks_before_applying_cap() {
    let malformed_jwk: Jwk = serde_json::from_value(serde_json::json!({
        "kty": "RSA",
        "use": "sig",
        "alg": "RS256",
        "n": "!!!not-base64!!!",
        "e": "AQAB"
    }))
    .unwrap();
    let valid_jwk: Jwk = serde_json::from_value(serde_json::json!({
        "kty": "RSA",
        "use": "sig",
        "alg": "RS256",
        "n": "AQAB",
        "e": "AQAB"
    }))
    .unwrap();

    let mut keys = vec![malformed_jwk.clone(); MAX_CANDIDATE_KEYS + 2];
    keys.push(valid_jwk.clone());
    let candidates = OidcValidator::find_candidate_keys(&JwkSet { keys }, None, Algorithm::RS256);
    assert_eq!(candidates.len(), 1);

    let mut many_keys = vec![malformed_jwk; MAX_CANDIDATE_KEYS + 2];
    many_keys.extend(std::iter::repeat_n(valid_jwk, MAX_CANDIDATE_KEYS + 3));
    let capped =
        OidcValidator::find_candidate_keys(&JwkSet { keys: many_keys }, None, Algorithm::RS256);
    assert_eq!(capped.len(), MAX_CANDIDATE_KEYS);
}

#[tokio::test]
async fn verify_detailed_distinguishes_backend_failures_from_invalid_credentials() {
    // Bind and immediately drop a loopback TCP listener so connections fail fast with
    // ECONNREFUSED rather than waiting for DNS or connect timeouts.
    let closed_listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let closed_addr = closed_listener.local_addr().unwrap();
    drop(closed_listener);
    let closed_base = format!("http://{closed_addr}");

    let oidc = OidcValidator::new(OidcAuthConfig::new(&closed_base, "jj-server")).unwrap();
    assert!(matches!(
        oidc.verify_detailed("not-a-jwt").await,
        Err(VerifyError::InvalidCredential(_))
    ));

    let b64 = |val: &serde_json::Value| {
        base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(serde_json::to_vec(val).unwrap())
    };
    let matching_iss_jwt = format!(
        "{}.{}.dummysig",
        b64(&serde_json::json!({"alg": "RS256", "typ": "JWT"})),
        b64(&serde_json::json!({"iss": closed_base, "sub": "actor-1"}))
    );
    assert!(matches!(
        oidc.verify_detailed(&matching_iss_jwt).await,
        Err(VerifyError::Backend(_))
    ));
    assert!(matches!(
        oidc.verify_detailed(&matching_iss_jwt).await,
        Err(VerifyError::Backend(_))
    ));

    let k8s =
        K8sTokenReviewValidator::new(K8sTokenReviewConfig::new(&closed_base, "jj-server")).unwrap();
    assert!(matches!(
        k8s.verify_detailed("some-sa-token").await,
        Err(VerifyError::InvalidCredential(_))
    ));
    let k8s_jwt = make_test_k8s_sa_jwt("some-sa-token");
    assert!(matches!(
        k8s.verify_detailed(&k8s_jwt).await,
        Err(VerifyError::Backend(_))
    ));
}

#[test]
fn apply_commit_actor_attribution_overwrites_and_strips_spoofed_values() {
    let mut commit = jj_server_common::backend::Commit::default();
    commit
        .external_ids
        .insert(ACTOR_SUB_EXTERNAL_ID_KEY.to_string(), b"spoof-sub".to_vec());
    commit
        .external_ids
        .insert(ACTOR_UID_EXTERNAL_ID_KEY.to_string(), b"spoof-uid".to_vec());
    commit
        .external_ids
        .insert("git-sha1".to_string(), vec![0xaa; 20]);

    let actor = CallerIdentity {
        subject: "real-sub".to_string(),
        actor_uid: Some("real-uid".to_string()),
        actor_name: Some("agent".to_string()),
        atespace: Some("ns".to_string()),
        is_worker_for_actor: false,
        kind: CallerKind::OidcActor,
    };
    apply_commit_actor_attribution(Some(&actor), &mut commit);
    assert_eq!(
        commit.external_ids.get(ACTOR_SUB_EXTERNAL_ID_KEY),
        Some(&b"real-sub".to_vec())
    );
    assert_eq!(
        commit.external_ids.get(ACTOR_UID_EXTERNAL_ID_KEY),
        Some(&b"real-uid".to_vec())
    );
    assert_eq!(commit.external_ids.get("git-sha1"), Some(&vec![0xaa; 20]));

    // Identity without actor_uid clears any previously supplied actor-uid.
    let user_without_uid = CallerIdentity {
        subject: "human@example.com".to_string(),
        actor_uid: None,
        actor_name: None,
        atespace: None,
        is_worker_for_actor: false,
        kind: CallerKind::OidcUser,
    };
    apply_commit_actor_attribution(Some(&user_without_uid), &mut commit);
    assert_eq!(
        commit.external_ids.get(ACTOR_SUB_EXTERNAL_ID_KEY),
        Some(&b"human@example.com".to_vec())
    );
    assert!(!commit.external_ids.contains_key(ACTOR_UID_EXTERNAL_ID_KEY));

    // Static token and unauthenticated callers strip spoofed actor headers.
    commit
        .external_ids
        .insert(ACTOR_SUB_EXTERNAL_ID_KEY.to_string(), b"spoof".to_vec());
    commit
        .external_ids
        .insert(ACTOR_UID_EXTERNAL_ID_KEY.to_string(), b"spoof".to_vec());
    let static_caller = CallerIdentity {
        subject: "static-bearer-token".to_string(),
        actor_uid: None,
        actor_name: None,
        atespace: None,
        is_worker_for_actor: false,
        kind: CallerKind::StaticToken,
    };
    apply_commit_actor_attribution(Some(&static_caller), &mut commit);
    assert!(!commit.external_ids.contains_key(ACTOR_SUB_EXTERNAL_ID_KEY));
    assert!(!commit.external_ids.contains_key(ACTOR_UID_EXTERNAL_ID_KEY));
    assert_eq!(commit.external_ids.get("git-sha1"), Some(&vec![0xaa; 20]));

    commit
        .external_ids
        .insert(ACTOR_SUB_EXTERNAL_ID_KEY.to_string(), b"spoof".to_vec());
    apply_commit_actor_attribution(None, &mut commit);
    assert!(!commit.external_ids.contains_key(ACTOR_SUB_EXTERNAL_ID_KEY));
}

#[test]
fn discovery_document_requires_exact_issuer_and_blocks_https_downgrade() {
    // Missing `issuer` field fails deserialization.
    assert!(
        serde_json::from_str::<OidcDiscoveryDocument>(
            r#"{"jwks_uri":"https://idp.example.com/jwks"}"#
        )
        .is_err()
    );

    let doc = OidcDiscoveryDocument {
        issuer: "https://idp.example.com".to_string(),
        jwks_uri: "https://idp.example.com/jwks.json".to_string(),
    };
    assert_eq!(
        validate_discovery_document("https://idp.example.com", &doc).unwrap(),
        "https://idp.example.com/jwks.json"
    );

    // Trailing-slash mismatch fails exact issuer equality.
    let slash_doc = OidcDiscoveryDocument {
        issuer: "https://idp.example.com/".to_string(),
        jwks_uri: "https://idp.example.com/jwks.json".to_string(),
    };
    assert!(validate_discovery_document("https://idp.example.com", &slash_doc).is_err());

    // HTTPS issuer (including uppercase scheme) must reject a discovered HTTP loopback
    // jwks_uri downgrade.
    let downgrade_doc = OidcDiscoveryDocument {
        issuer: "https://idp.example.com".to_string(),
        jwks_uri: "http://127.0.0.1:8080/jwks.json".to_string(),
    };
    assert!(validate_discovery_document("https://idp.example.com", &downgrade_doc).is_err());
    let upper_downgrade_doc = OidcDiscoveryDocument {
        issuer: "HTTPS://idp.example.com".to_string(),
        jwks_uri: "http://127.0.0.1:8080/jwks.json".to_string(),
    };
    assert!(validate_discovery_document("HTTPS://idp.example.com", &upper_downgrade_doc).is_err());

    // HTTP loopback test issuer may use HTTP loopback jwks_uri.
    let loopback_doc = OidcDiscoveryDocument {
        issuer: "http://127.0.0.1:8080".to_string(),
        jwks_uri: "http://127.0.0.1:8080/jwks.json".to_string(),
    };
    assert_eq!(
        validate_discovery_document("http://127.0.0.1:8080", &loopback_doc).unwrap(),
        "http://127.0.0.1:8080/jwks.json"
    );
}

// Self-signed test CA certificate (public cert only; private key discarded at generation).
const TEST_CA_CERT_PEM: &str = "\
-----BEGIN CERTIFICATE-----
MIIBnDCCAUGgAwIBAgIUC3UI/l6tsu/bw8Gp3zpuDDIOrI8wCgYIKoZIzj0EAwIw
IjEgMB4GA1UEAwwXamotY29tbWl0LWNsb3VkLXRlc3QtY2EwIBcNMjYxMTI4MDk1
NjEyWhgPMjEyNjExMDQwOTU2MTJaMCIxIDAeBgNVBAMMF2pqLWNvbW1pdC1jbG91
ZC10ZXN0LWNhMFkwEwYHKoZIzj0CAQYIKoZIzj0DAQcDQgAE6G6VnaGYUAo5u0YR
MDxuX9id8bbXJe+ps36UffpYfLM+56pxSVmjbbyp0URdFKP+zj7HB1FXGAaviaTf
OqTgE6NTMFEwHQYDVR0OBBYEFDI32B7+EeDOSi5TY0LCwevTCwIUMB8GA1UdIwQY
MBaAFDI32B7+EeDOSi5TY0LCwevTCwIUMA8GA1UdEwEB/wQFMAMBAf8wCgYIKoZI
zj0EAwIDSQAwRgIhAL01KoK+K9QYmq8DaqcWYCYjnmTFVze8U3DWgCUBGR7LAiEA
mZJ0rH7HZonvBSqqe13cpyxy/+CUJEaEjoqDrOViYkc=
-----END CERTIFICATE-----
";

#[test]
fn endpoint_url_validation_rejects_ascii_control_characters() {
    // Leading/trailing ASCII spaces still trim.
    let spaced = OidcValidator::new(OidcAuthConfig::new(
        " https://idp.example.com ",
        "jj-server",
    ))
    .unwrap();
    assert_eq!(spaced.issuer(), "https://idp.example.com");

    // Embedded and leading/trailing tab, CR, and LF must fail closed across all URL surfaces.
    for bad_url in [
        "ht\ttps://idp.example.com",
        "h\nttps://idp.example.com",
        "h\rttps://idp.example.com",
        "https://idp.example.com/\tjwks.json",
        "https://idp.example.com/jw\r\nks.json",
        "\thttps://idp.example.com",
        "https://idp.example.com\n",
    ] {
        assert!(
            OidcValidator::new(OidcAuthConfig::new(bad_url, "jj-server")).is_err(),
            "OIDC issuer must reject control chars: {bad_url:?}"
        );

        let mut explicit_jwks = OidcAuthConfig::new("https://idp.example.com", "jj-server");
        explicit_jwks.jwks_uri = Some(bad_url.to_string());
        assert!(
            OidcValidator::new(explicit_jwks).is_err(),
            "explicit OIDC jwks_uri must reject control chars: {bad_url:?}"
        );

        let discovered_doc = OidcDiscoveryDocument {
            issuer: "https://idp.example.com".to_string(),
            jwks_uri: bad_url.to_string(),
        };
        assert!(
            validate_discovery_document("https://idp.example.com", &discovered_doc).is_err(),
            "discovered OIDC jwks_uri must reject control chars: {bad_url:?}"
        );

        assert!(
            K8sTokenReviewValidator::new(K8sTokenReviewConfig::new(bad_url, "jj-server")).is_err(),
            "K8s TokenReview URL must reject control chars: {bad_url:?}"
        );
    }

    // Even if `validate_discovery_document` is called directly with an unvalidated control-char
    // HTTPS issuer, it must fail closed rather than bypassing the HTTP downgrade guard.
    let tab_issuer = "ht\ttps://idp.example.com";
    let downgrade_doc = OidcDiscoveryDocument {
        issuer: tab_issuer.to_string(),
        jwks_uri: "http://127.0.0.1:8080/jwks.json".to_string(),
    };
    assert!(validate_discovery_document(tab_issuer, &downgrade_doc).is_err());

    // Full TokenReview API path with embedded control characters must also be rejected.
    for bad_full in [
        "https://kubernetes.default.svc/apis/authentication.k8s.io/v1/token\treviews",
        "https://kubernetes.default.svc/apis/authentication.k8s.io/v1/token\nreviews",
        "https://kubernetes.default.svc/apis/authentication.k8s.io/v1/token\rreviews",
    ] {
        assert!(
            K8sTokenReviewValidator::new(K8sTokenReviewConfig::new(bad_full, "jj-server")).is_err(),
            "full TokenReview URL must reject control chars: {bad_full:?}"
        );
    }
}

#[test]
fn custom_pem_ca_cert_bundle_accepts_valid_and_rejects_oversized() {
    let valid_ca = TempTokenFile::new(TEST_CA_CERT_PEM);
    let mut oidc_cfg = OidcAuthConfig::new("https://idp.example.com", "jj-server");
    oidc_cfg.ca_cert = Some(valid_ca.0.clone());
    assert!(OidcValidator::new(oidc_cfg).is_ok());

    let mut k8s_cfg = K8sTokenReviewConfig::new("https://kubernetes.default.svc", "jj-server");
    k8s_cfg.ca_cert = Some(valid_ca.0.clone());
    assert!(K8sTokenReviewValidator::new(k8s_cfg).is_ok());

    let oversized_ca = TempTokenFile::new(&"a".repeat((MAX_CA_CERT_FILE_BYTES as usize) + 1));
    let mut oidc_oversized = OidcAuthConfig::new("https://idp.example.com", "jj-server");
    oidc_oversized.ca_cert = Some(oversized_ca.0.clone());
    let oidc_err = OidcValidator::new(oidc_oversized).unwrap_err();
    assert!(oidc_err.contains("exceeds maximum size"), "{oidc_err}");

    let mut k8s_oversized =
        K8sTokenReviewConfig::new("https://kubernetes.default.svc", "jj-server");
    k8s_oversized.ca_cert = Some(oversized_ca.0.clone());
    let k8s_err = K8sTokenReviewValidator::new(k8s_oversized).unwrap_err();
    assert!(k8s_err.contains("exceeds maximum size"), "{k8s_err}");

    let bad_ca = TempTokenFile::new("not a PEM certificate");
    let mut k8s_bad_ca = K8sTokenReviewConfig::new("https://kubernetes.default.svc", "jj-server");
    k8s_bad_ca.ca_cert = Some(bad_ca.0.clone());
    assert!(K8sTokenReviewValidator::new(k8s_bad_ca).is_err());
}

#[tokio::test]
async fn k8s_tokenreview_bounds_in_flight_entries_and_permit_wait_timeout() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    let (gate_tx, gate_rx) = tokio::sync::watch::channel(false);
    let requests = Arc::new(AtomicUsize::new(0));
    let req_counter = Arc::clone(&requests);

    let app = axum::Router::new().route(
        "/apis/authentication.k8s.io/v1/tokenreviews",
        axum::routing::post(move || {
            let counter = Arc::clone(&req_counter);
            let mut rx = gate_rx.clone();
            async move {
                counter.fetch_add(1, Ordering::SeqCst);
                let _ = rx.wait_for(|&open| open).await;
                (
                    axum::http::StatusCode::CREATED,
                    axum::Json(serde_json::json!({
                        "apiVersion": "authentication.k8s.io/v1",
                        "kind": "TokenReview",
                        "status": {
                            "authenticated": true,
                            "audiences": ["jj-server"],
                            "user": {
                                "username": "system:serviceaccount:ns:sa",
                                "uid": "sa-uid-1"
                            }
                        }
                    })),
                )
            }
        }),
    );

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let validator = Arc::new(
        K8sTokenReviewValidator::with_limits_for_test(
            K8sTokenReviewConfig::new(format!("http://{addr}"), "jj-server"),
            Duration::from_secs(30),
            1,
            2,
            Duration::from_millis(120),
        )
        .unwrap(),
    );

    let tok_1 = make_test_k8s_sa_jwt("tok-1");
    let tok_2 = make_test_k8s_sa_jwt("tok-2");
    let tok_3 = make_test_k8s_sa_jwt("tok-3");

    // Occupy the single outbound semaphore permit with `tok_1`.
    let flight_1 = tokio::spawn({
        let v = Arc::clone(&validator);
        let tok = tok_1.clone();
        async move { v.verify_detailed(&tok).await }
    });
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while requests.load(Ordering::SeqCst) < 1 {
        assert!(tokio::time::Instant::now() < deadline);
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    // Fill the remaining `in_flight` slot with `tok_2` (blocked waiting for semaphore permit)
    // and coalesce a second caller onto `tok_2`.
    let flight_2 = tokio::spawn({
        let v = Arc::clone(&validator);
        let tok = tok_2.clone();
        async move { v.verify_detailed(&tok).await }
    });
    while validator.in_flight_len() < 2 {
        assert!(tokio::time::Instant::now() < deadline);
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    let flight_2_waiter = tokio::spawn({
        let v = Arc::clone(&validator);
        let tok = tok_2.clone();
        async move { v.verify_detailed(&tok).await }
    });
    tokio::task::yield_now().await;

    // A third distinct token must immediately fast-fail with the in-flight limit error while
    // `in_flight` stays capped at 2.
    let overflow_start = tokio::time::Instant::now();
    let overflow_err = validator
        .verify_detailed(&tok_3)
        .await
        .expect_err("distinct token beyond max_in_flight must fast-fail");
    assert!(
        overflow_start.elapsed() < Duration::from_millis(80),
        "in-flight cap rejection should be immediate"
    );
    match overflow_err {
        VerifyError::Backend(msg) => {
            assert!(msg.contains("in-flight limit reached"), "{msg}");
        }
        other => panic!("expected Backend error, got {other:?}"),
    }

    // Both the queued leader (`tok_2`) and its coalesced waiter must time out via
    // `guard.complete` without issuing another outbound request or retrying onto the queue.
    let (res_2, res_2_waiter) = tokio::join!(flight_2, flight_2_waiter);
    for (label, res) in [
        ("leader", res_2.unwrap()),
        ("waiter", res_2_waiter.unwrap()),
    ] {
        match res {
            Err(VerifyError::Backend(msg)) => {
                assert!(
                    msg.contains("concurrency queue timed out"),
                    "{label}: unexpected message {msg}"
                );
            }
            other => panic!("{label}: expected queue timeout Backend error, got {other:?}"),
        }
    }
    assert_eq!(
        requests.load(Ordering::SeqCst),
        1,
        "timed-out leader and coalesced waiter must not hit TokenReview server"
    );

    // Releasing `tok_1` drains `in_flight` back to zero and allows `tok_3` to succeed.
    let _ = gate_tx.send(true);
    let id_1 = flight_1.await.unwrap().expect("tok-1 should succeed");
    assert_eq!(id_1.identity.subject, "system:serviceaccount:ns:sa");
    assert_eq!(validator.in_flight_len(), 0);

    let id_3 = validator
        .verify_detailed(&tok_3)
        .await
        .expect("tok-3 should succeed once capacity frees");
    assert_eq!(id_3.identity.subject, "system:serviceaccount:ns:sa");
    assert_eq!(validator.in_flight_len(), 0);

    server.abort();
}

#[test]
fn backend_warn_rate_limiter_emits_suppresses_and_resets_across_windows() {
    let interval = Duration::from_secs(30);
    let limiter = BackendWarnRateLimiter::new(interval);
    let t0 = Instant::now();

    assert_eq!(limiter.record_at(t0), Some(0));
    assert_eq!(limiter.record_at(t0), None);
    assert_eq!(limiter.record_at(t0 + Duration::from_secs(10)), None);
    assert_eq!(
        limiter.record_at(t0 + interval - Duration::from_nanos(1)),
        None
    );

    // Once the interval elapses, the next failure emits with the exact suppressed count and
    // resets the window cleanly.
    let t1 = t0 + interval + Duration::from_secs(2);
    assert_eq!(limiter.record_at(t1), Some(3));
    assert_eq!(limiter.record_at(t1 + Duration::from_secs(1)), None);
    assert_eq!(limiter.record_at(t1 + interval), Some(1));
    assert_eq!(limiter.record_at(t1 + interval * 2), Some(0));
}

#[test]
fn backend_warn_rate_limiter_handles_boundaries_out_of_order_and_zero_interval() {
    let interval = Duration::from_secs(30);
    let t_before = Instant::now();
    let limiter = BackendWarnRateLimiter::new(interval);

    // Timestamps earlier than limiter construction still work without clamping or panicking.
    assert_eq!(limiter.record_at(t_before), Some(0));
    assert_eq!(
        limiter.record_at(t_before + interval - Duration::from_nanos(1)),
        None
    );
    assert_eq!(limiter.record_at(t_before + interval), Some(1));

    // Out-of-order timestamps (`now < last_logged`) do not panic and must not move `last_logged`
    // backwards.
    let t_anchor = t_before + Duration::from_secs(100);
    assert_eq!(limiter.record_at(t_anchor), Some(0));
    assert_eq!(limiter.record_at(t_before), None);
    assert_eq!(limiter.record_at(t_anchor - Duration::from_secs(5)), None);
    // If `last_logged` had regressed to `t_before` or `t_anchor - 5s`, `t_anchor + 26s` would have
    // emitted early; it must remain suppressed until `t_anchor + interval`.
    assert_eq!(limiter.record_at(t_anchor + Duration::from_secs(26)), None);
    assert_eq!(limiter.record_at(t_anchor + interval), Some(3));

    // Zero interval emits every event immediately without suppression, even for equal or earlier
    // timestamps.
    let zero_limiter = BackendWarnRateLimiter::new(Duration::ZERO);
    assert_eq!(zero_limiter.record_at(t_anchor), Some(0));
    assert_eq!(zero_limiter.record_at(t_anchor), Some(0));
    assert_eq!(zero_limiter.record_at(t_before), Some(0));
}

#[test]
fn backend_warn_rate_limiter_is_exact_under_concurrent_contention() {
    use std::sync::Barrier;

    const THREADS: usize = 16;
    let interval = Duration::from_secs(30);
    let limiter = Arc::new(BackendWarnRateLimiter::new(interval));
    let barrier = Arc::new(Barrier::new(THREADS));
    let t0 = Instant::now();

    let handles: Vec<_> = (0..THREADS)
        .map(|_| {
            let limiter = Arc::clone(&limiter);
            let barrier = Arc::clone(&barrier);
            std::thread::spawn(move || {
                barrier.wait();
                let r1 = limiter.record_at(t0);
                barrier.wait();
                let r2 = limiter.record_at(t0 + Duration::from_secs(15));
                barrier.wait();
                let r3 = limiter.record_at(t0 + interval);
                [r1, r2, r3]
            })
        })
        .collect();

    let mut emitted_per_phase = [0usize; 3];
    let mut suppressed_per_phase = [0u64; 3];
    for handle in handles {
        let results = handle.join().unwrap();
        for (phase, res) in results.into_iter().enumerate() {
            if let Some(suppressed) = res {
                emitted_per_phase[phase] += 1;
                suppressed_per_phase[phase] += suppressed;
            }
        }
    }

    assert_eq!(emitted_per_phase, [1, 0, 1]);
    assert_eq!(suppressed_per_phase, [0, 0, (THREADS * 2 - 1) as u64]);

    let final_suppressed = limiter
        .record_at(t0 + interval * 2)
        .expect("closing window must emit");
    assert_eq!(final_suppressed, (THREADS - 1) as u64);

    let total_emitted = emitted_per_phase.iter().sum::<usize>() as u64 + 1;
    let total_suppressed = suppressed_per_phase.iter().sum::<u64>() + final_suppressed;
    assert_eq!(total_emitted + total_suppressed, (THREADS * 3 + 1) as u64);

    // Interleaved contention across multiple windows must also conserve every event.
    const INTERLEAVED_THREADS: usize = 8;
    const EVENTS_PER_THREAD: usize = 50;
    let multi_limiter = Arc::new(BackendWarnRateLimiter::new(interval));
    let multi_barrier = Arc::new(Barrier::new(INTERLEAVED_THREADS));
    let multi_handles: Vec<_> = (0..INTERLEAVED_THREADS)
        .map(|tid| {
            let limiter = Arc::clone(&multi_limiter);
            let barrier = Arc::clone(&multi_barrier);
            std::thread::spawn(move || {
                barrier.wait();
                let mut emitted = 0u64;
                let mut suppressed = 0u64;
                for i in 0..EVENTS_PER_THREAD {
                    let window = ((i + tid) % 5) as u32;
                    let ts = t0 + interval * window + Duration::from_millis((i % 7) as u64);
                    if let Some(s) = limiter.record_at(ts) {
                        emitted += 1;
                        suppressed += s;
                    }
                }
                (emitted, suppressed)
            })
        })
        .collect();

    let mut total_multi_emitted = 0u64;
    let mut total_multi_suppressed = 0u64;
    for handle in multi_handles {
        let (e, s) = handle.join().unwrap();
        total_multi_emitted += e;
        total_multi_suppressed += s;
    }
    let trailing = multi_limiter
        .record_at(t0 + interval * 10)
        .expect("trailing window flush must emit");
    total_multi_emitted += 1;
    total_multi_suppressed += trailing;
    assert_eq!(
        total_multi_emitted + total_multi_suppressed,
        (INTERLEAVED_THREADS * EVENTS_PER_THREAD + 1) as u64
    );
    assert!(total_multi_emitted <= 6);
}

#[tokio::test]
async fn server_auth_state_rate_limits_oidc_and_k8s_backend_failures_independently() {
    let closed_listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let closed_addr = closed_listener.local_addr().unwrap();
    drop(closed_listener);
    let closed_base = format!("http://{closed_addr}");

    let layer = ServerAuthLayer::new(ServerAuthConfig {
        oidc: Some(OidcAuthConfig::new(&closed_base, "jj-server")),
        k8s_tokenreview: Some(K8sTokenReviewConfig::new(&closed_base, "jj-server")),
        ..Default::default()
    })
    .unwrap();
    let state = &layer.inner;

    assert!(!state.oidc_backend_warn_limiter.has_logged());
    assert_eq!(state.oidc_backend_warn_limiter.suppressed_count(), 0);
    assert!(!state.k8s_backend_warn_limiter.has_logged());
    assert_eq!(state.k8s_backend_warn_limiter.suppressed_count(), 0);

    let b64 = |val: &serde_json::Value| {
        base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(serde_json::to_vec(val).unwrap())
    };
    let invalid_alg_oidc_jwt = format!(
        "{}.{}.dummysig",
        b64(&serde_json::json!({"alg": "none", "typ": "JWT"})),
        b64(&serde_json::json!({"iss": closed_base, "sub": "actor-1"}))
    );
    // Invalid credentials must not trigger either backend warning limiter.
    assert_eq!(
        state
            .authenticate_bearer_token(&invalid_alg_oidc_jwt)
            .await
            .unwrap_err()
            .code(),
        Code::Unauthenticated
    );
    assert!(!state.oidc_backend_warn_limiter.has_logged());
    assert!(!state.k8s_backend_warn_limiter.has_logged());

    // Repeated OIDC backend failures rate-limit only the OIDC limiter and return UNAVAILABLE
    // (never UNAUTHENTICATED) so callers and daemons do not misinterpret outages as revocation.
    let matching_iss_jwt = format!(
        "{}.{}.dummysig",
        b64(&serde_json::json!({"alg": "RS256", "typ": "JWT"})),
        b64(&serde_json::json!({"iss": closed_base, "sub": "actor-1"}))
    );
    for expected_suppressed in [0, 1, 2] {
        let err = state
            .authenticate_bearer_token(&matching_iss_jwt)
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::Unavailable);
        assert_eq!(
            err.message(),
            "authentication backend temporarily unavailable"
        );
        assert!(state.oidc_backend_warn_limiter.has_logged());
        assert_eq!(
            state.oidc_backend_warn_limiter.suppressed_count(),
            expected_suppressed
        );
        assert!(!state.k8s_backend_warn_limiter.has_logged());
        assert_eq!(state.k8s_backend_warn_limiter.suppressed_count(), 0);
    }

    // Non-JWT opaque tokens are pre-filtered before touching TokenReview or its backend limiter.
    assert_eq!(
        state
            .authenticate_bearer_token("not-a-jwt-junk")
            .await
            .unwrap_err()
            .code(),
        Code::Unauthenticated
    );
    assert!(!state.k8s_backend_warn_limiter.has_logged());
    assert_eq!(state.k8s_backend_warn_limiter.suppressed_count(), 0);

    // Kubernetes TokenReview failures use their own independent limiter, return UNAVAILABLE
    // (never UNAUTHENTICATED), and emit immediately even while OIDC warnings are suppressed.
    let k8s_sa_jwt = make_test_k8s_sa_jwt("k8s-sa-token");
    for expected_suppressed in [0, 1] {
        let err = state
            .authenticate_bearer_token(&k8s_sa_jwt)
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::Unavailable);
        assert_eq!(
            err.message(),
            "authentication backend temporarily unavailable"
        );
        assert!(state.k8s_backend_warn_limiter.has_logged());
        assert_eq!(
            state.k8s_backend_warn_limiter.suppressed_count(),
            expected_suppressed
        );
        assert_eq!(state.oidc_backend_warn_limiter.suppressed_count(), 2);
    }
}
#[test]
fn compute_stable_caller_key_isolates_claims_and_skips_static_tokens() {
    let base = CallerIdentity {
        subject: "actor/dev/coder-1".to_string(),
        actor_uid: Some("uid-1".to_string()),
        actor_name: Some("coder-1".to_string()),
        atespace: Some("dev".to_string()),
        is_worker_for_actor: false,
        kind: CallerKind::OidcActor,
    };
    let key = compute_stable_caller_key(&base, "https://idp.example", Some("jj-server"))
        .expect("OIDC actor emits stable caller key");
    assert!(jj_server_common::is_valid_caller_key_hex(&key));
    assert_eq!(
        compute_stable_caller_key(&base, "https://idp.example", Some("jj-server")).as_deref(),
        Some(key.as_str()),
        "identical verified claims must hash deterministically"
    );

    // Every security-relevant field or authority change must yield a distinct key.
    let mut worker = base.clone();
    worker.is_worker_for_actor = true;
    assert_ne!(
        compute_stable_caller_key(&worker, "https://idp.example", Some("jj-server")).unwrap(),
        key
    );

    let mut diff_uid = base.clone();
    diff_uid.actor_uid = Some("uid-2".to_string());
    assert_ne!(
        compute_stable_caller_key(&diff_uid, "https://idp.example", Some("jj-server")).unwrap(),
        key
    );

    let mut diff_kind = base.clone();
    diff_kind.kind = CallerKind::OidcUser;
    assert_ne!(
        compute_stable_caller_key(&diff_kind, "https://idp.example", Some("jj-server")).unwrap(),
        key
    );

    assert_ne!(
        compute_stable_caller_key(&base, "https://other-idp.example", Some("jj-server")).unwrap(),
        key
    );
    assert_ne!(
        compute_stable_caller_key(&base, "https://idp.example", Some("other-aud")).unwrap(),
        key
    );

    let k8s = CallerIdentity {
        subject: "system:serviceaccount:ns:sa".to_string(),
        actor_uid: Some("k8s-uid-1".to_string()),
        actor_name: None,
        atespace: None,
        is_worker_for_actor: false,
        kind: CallerKind::K8sServiceAccount,
    };
    let k8s_key = compute_stable_caller_key(
        &k8s,
        "https://k8s.example/apis/authentication.k8s.io/v1/tokenreviews",
        None,
    )
    .expect("K8s SA emits stable caller key");
    assert!(jj_server_common::is_valid_caller_key_hex(&k8s_key));
    assert_ne!(k8s_key, key);

    let static_id = CallerIdentity {
        subject: "static-bearer-token".to_string(),
        actor_uid: None,
        actor_name: None,
        atespace: None,
        is_worker_for_actor: false,
        kind: CallerKind::StaticToken,
    };
    assert_eq!(
        compute_stable_caller_key(&static_id, "static", None),
        None,
        "static tokens must not emit a shared verified caller key"
    );
}

#[tokio::test]
async fn authorized_store_enforces_actor_repo_suffix_unconditionally_across_all_repo_writes() {
    use std::collections::HashMap;

    use jj_server_common::op_store::{Operation, OperationMetadata, View};
    use jj_server_common::workspace::WorkspaceState;

    use crate::hash_utils::{hash_operation, hash_view};
    use crate::store::CompositeStore;

    let raw_store = Arc::new(CompositeStore::in_memory());
    raw_store
        .register_project("shared-proj", None)
        .await
        .unwrap();
    raw_store
        .register_repo_in_project("a1b2c3d4_other_coder-1", Some("shared-proj"), None)
        .await
        .unwrap();

    let mut oidc_cfg = OidcAuthConfig::new("https://idp.example.com", "jj-server");
    oidc_cfg.enforce_actor_repo_suffix = true;
    let auth_cfg = ServerAuthConfig {
        oidc: Some(oidc_cfg),
        ..Default::default()
    };
    let factory = AuthorizedStoreFactory::from_auth_config(raw_store, &auth_cfg);
    assert!(factory.enforce_actor_repo_suffix());

    let actor = CallerIdentity {
        subject: "system:actor:demo:coder-1".to_string(),
        actor_uid: Some("uid-actor-1".to_string()),
        actor_name: Some("coder-1".to_string()),
        atespace: Some("demo".to_string()),
        is_worker_for_actor: false,
        kind: CallerKind::OidcActor,
    };
    let mut actor_req = tonic::Request::new(());
    actor_req.extensions_mut().insert(actor.clone());

    let own_repo = "a1b2c3d4_demo_coder-1";
    let foreign_repo = "a1b2c3d4_other_coder-1";

    // `authorize_repo_write` rejects foreign repositories immediately.
    assert_eq!(
        factory
            .authorize_repo_write(&actor_req, foreign_repo)
            .err()
            .expect("foreign repo write must be denied")
            .code(),
        Code::PermissionDenied
    );

    // Even when obtaining a generic write handle via `authorize_write` (without calling
    // `authorize_repo_write`), every repository-scoped write method enforces actor suffix policy
    // unconditionally.
    let writer = factory.authorize_write(&actor_req).unwrap();
    assert_eq!(
        writer
            .resolve_registration_repo_id(None)
            .unwrap_err()
            .code(),
        Code::InvalidArgument
    );
    assert_eq!(
        writer
            .resolve_registration_repo_id(Some(foreign_repo.to_string()))
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );
    assert_eq!(
        writer
            .register_repo_in_project(foreign_repo, Some("shared-proj"), None)
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );
    assert_eq!(
        writer
            .delete_repository(foreign_repo, Some("shared-proj"))
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );

    let view = View {
        head_ids: vec![jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec()],
        wc_commit_ids: HashMap::new(),
        local_bookmarks: HashMap::new(),
        remote_bookmarks: HashMap::new(),
    };
    let view_id = hash_view(&view).unwrap();
    let op = Operation {
        view_id: view_id.clone(),
        parents: vec![jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec()],
        metadata: Some(OperationMetadata {
            description: "actor op".to_string(),
            ..Default::default()
        }),
        commit_predecessors: Vec::new(),
        commit_predecessors_set: true,
    };
    let op_id = hash_operation(&op).unwrap();

    assert_eq!(
        writer
            .put_view(foreign_repo, &view_id, &view)
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );
    assert_eq!(
        writer
            .put_operation(foreign_repo, &op_id, &op)
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );
    assert_eq!(
        writer
            .update_op_heads(
                foreign_repo,
                &[jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec()],
                &op_id
            )
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );
    assert_eq!(
        writer
            .publish_operation(
                foreign_repo,
                &view_id,
                &view,
                &op_id,
                &op,
                &[jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec()],
            )
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );
    let ks = crate::reconcile_op_heads::ReconcileKillSwitch::try_from_repo_lists(
        Vec::<&str>::new(),
        [foreign_repo],
    )
    .unwrap();
    let ks_metrics = crate::metrics::ServerMetrics::new();
    assert_eq!(
        writer
            .reconcile_op_heads(foreign_repo, Some(&ks), Some(&ks_metrics))
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );
    assert_eq!(
        ks_metrics.snapshot().reconcile_kill_switch_quarantine_total,
        0,
        "authorization must reject foreign repos before kill-switch quarantine runs"
    );
    let foreign_ws = WorkspaceState {
        repo_id: foreign_repo.to_string(),
        user: "coder-1".to_string(),
        workspace_name: "default".to_string(),
        commit_id: jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec(),
        operation_id: jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec(),
        tree_ids: vec![jj_server_common::EMPTY_TREE_ID_BYTES.to_vec()],
        sparse_patterns: vec![String::new()],
        sparse_patterns_set: true,
        ..Default::default()
    };
    assert_eq!(
        writer
            .put_workspace_cas_for_project("shared-proj", &foreign_ws, None)
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );
    assert_eq!(
        writer
            .delete_workspace(foreign_repo, "default")
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );

    // The same actor succeeds on every repository-scoped write against its own repository.
    assert_eq!(
        writer
            .resolve_registration_repo_id(Some(own_repo.to_string()))
            .unwrap(),
        own_repo
    );
    let bound_proj = writer
        .register_repo_in_project(own_repo, Some("shared-proj"), None)
        .await
        .unwrap();
    assert_eq!(bound_proj, "shared-proj");
    writer.put_view(own_repo, &view_id, &view).await.unwrap();
    writer.put_operation(own_repo, &op_id, &op).await.unwrap();
    let heads = writer
        .update_op_heads(
            own_repo,
            &[jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec()],
            &op_id,
        )
        .await
        .unwrap();
    assert_eq!(heads, vec![op_id.clone()]);
    let pub_heads = writer
        .publish_operation(own_repo, &view_id, &view, &op_id, &op, &[])
        .await
        .unwrap();
    assert_eq!(pub_heads, vec![op_id.clone()]);
    let rec = writer
        .reconcile_op_heads(own_repo, Some(&ks), Some(&ks_metrics))
        .await
        .unwrap();
    assert_eq!(rec.op_head, op_id);
    ks.set_mode(
        own_repo,
        crate::reconcile_op_heads::ReconcileRepoMode::Quarantine,
    )
    .unwrap();
    assert_eq!(
        writer
            .reconcile_op_heads(own_repo, Some(&ks), Some(&ks_metrics))
            .await
            .unwrap_err()
            .code(),
        Code::FailedPrecondition
    );
    assert_eq!(
        ks_metrics.snapshot().reconcile_kill_switch_quarantine_total,
        1
    );
    let own_ws = WorkspaceState {
        repo_id: own_repo.to_string(),
        ..foreign_ws
    };
    writer
        .put_workspace_cas_for_project("shared-proj", &own_ws, None)
        .await
        .unwrap();
    assert!(writer.delete_workspace(own_repo, "default").await.unwrap());
    assert!(
        writer
            .delete_repository(own_repo, Some("shared-proj"))
            .await
            .unwrap()
    );

    // `worker-for-actor` credentials are blocked at the write boundary while read handles succeed.
    let worker = CallerIdentity {
        is_worker_for_actor: true,
        ..actor
    };
    let mut worker_req = tonic::Request::new(());
    worker_req.extensions_mut().insert(worker);
    assert_eq!(
        factory
            .authorize_write(&worker_req)
            .err()
            .expect("worker-for-actor must be rejected by authorize_write")
            .code(),
        Code::PermissionDenied
    );
    assert_eq!(
        factory
            .authorize_repo_write(&worker_req, own_repo)
            .err()
            .expect("worker-for-actor must be rejected by authorize_repo_write")
            .code(),
        Code::PermissionDenied
    );
    let reader = factory.authorize_read(&worker_req);
    assert_eq!(
        reader
            .resolve_project_namespace("shared-proj", "read")
            .await
            .unwrap(),
        "shared-proj"
    );
}

#[tokio::test]
async fn authorized_store_put_commit_enforces_actor_attribution_unconditionally() {
    use std::collections::HashMap;

    use jj_server_common::backend::{Commit, Signature, Timestamp};

    use crate::store::CompositeStore;

    let raw_store = Arc::new(CompositeStore::in_memory());
    raw_store
        .register_project("attr-boundary-proj", None)
        .await
        .unwrap();
    let factory = AuthorizedStoreFactory::new(raw_store);

    let make_spoofed_commit = |desc: &str| {
        let mut external_ids = HashMap::new();
        // Include control chars in spoofed actor-sub to confirm stripping runs before validation.
        external_ids.insert(
            ACTOR_SUB_EXTERNAL_ID_KEY.to_string(),
            b"spoofed\x00sub".to_vec(),
        );
        external_ids.insert(
            ACTOR_UID_EXTERNAL_ID_KEY.to_string(),
            b"spoofed-uid".to_vec(),
        );
        external_ids.insert("custom-ref".to_string(), b"keep-me".to_vec());
        Commit {
            commit_id: Vec::new(),
            change_id: vec![0x42; jj_server_common::CHANGE_ID_LENGTH],
            parent_commit_ids: vec![jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec()],
            root_tree_id: vec![jj_server_common::EMPTY_TREE_ID_BYTES.to_vec()],
            description: desc.to_string(),
            author: Some(Signature {
                name: "Dev".to_string(),
                email: "dev@example.com".to_string(),
                timestamp: Some(Timestamp {
                    millis_since_epoch: 1_700_000_000_000,
                    tz_offset: 0,
                }),
            }),
            committer: Some(Signature {
                name: "Dev".to_string(),
                email: "dev@example.com".to_string(),
                timestamp: Some(Timestamp {
                    millis_since_epoch: 1_700_000_000_000,
                    tz_offset: 0,
                }),
            }),
            predecessors: Vec::new(),
            conflict_labels: Vec::new(),
            secure_sig: None,
            raw_git_commit: Vec::new(),
            external_ids,
        }
    };

    let cases: Vec<(Option<CallerIdentity>, Option<&[u8]>, Option<&[u8]>, &str)> = vec![
        (
            Some(CallerIdentity {
                subject: "system:actor:ns:bot".to_string(),
                actor_uid: Some("uid-bot-1".to_string()),
                actor_name: Some("bot".to_string()),
                atespace: Some("ns".to_string()),
                is_worker_for_actor: false,
                kind: CallerKind::OidcActor,
            }),
            Some(b"system:actor:ns:bot"),
            Some(b"uid-bot-1"),
            "oidc actor commit\n",
        ),
        (
            Some(CallerIdentity {
                subject: "alice@example.com".to_string(),
                actor_uid: None,
                actor_name: None,
                atespace: None,
                is_worker_for_actor: false,
                kind: CallerKind::OidcUser,
            }),
            Some(b"alice@example.com"),
            None,
            "oidc user commit\n",
        ),
        (
            Some(CallerIdentity {
                subject: "system:serviceaccount:ci:builder".to_string(),
                actor_uid: Some("k8s-uid-9".to_string()),
                actor_name: None,
                atespace: None,
                is_worker_for_actor: false,
                kind: CallerKind::K8sServiceAccount,
            }),
            Some(b"system:serviceaccount:ci:builder"),
            Some(b"k8s-uid-9"),
            "k8s sa commit\n",
        ),
        (
            Some(CallerIdentity {
                subject: "static-bearer-token".to_string(),
                actor_uid: None,
                actor_name: None,
                atespace: None,
                is_worker_for_actor: false,
                kind: CallerKind::StaticToken,
            }),
            None,
            None,
            "static token commit\n",
        ),
        (None, None, None, "unauthenticated commit\n"),
    ];

    let reader = factory.authorize_read_identity(None);
    for (identity, expected_sub, expected_uid, desc) in cases {
        let mut req = tonic::Request::new(());
        if let Some(id) = identity {
            req.extensions_mut().insert(id);
        }
        let writer = factory.authorize_write(&req).unwrap();
        let mut commit = make_spoofed_commit(desc);
        let commit_id = writer
            .put_commit("attr-boundary-proj", &mut commit)
            .await
            .unwrap();
        assert_eq!(commit.commit_id, commit_id);

        let persisted = reader
            .get_commit("attr-boundary-proj", &commit_id)
            .await
            .unwrap();
        assert_eq!(
            persisted
                .external_ids
                .get(ACTOR_SUB_EXTERNAL_ID_KEY)
                .map(Vec::as_slice),
            expected_sub,
            "unexpected actor-sub for {desc:?}"
        );
        assert_eq!(
            persisted
                .external_ids
                .get(ACTOR_UID_EXTERNAL_ID_KEY)
                .map(Vec::as_slice),
            expected_uid,
            "unexpected actor-uid for {desc:?}"
        );
        assert_eq!(
            persisted.external_ids.get("custom-ref").map(Vec::as_slice),
            Some(b"keep-me".as_slice()),
            "non-actor external_ids must be preserved for {desc:?}"
        );
    }
}
#[tokio::test]
async fn authorized_store_allows_shared_project_commit_writes_under_actor_repo_suffix_while_blocking_foreign_repo_writes()
 {
    use std::collections::HashMap;

    use bytes::Bytes;
    use jj_server_common::backend::{
        Commit, File, Signature, Timestamp, TreeEntry, TreeValue, tree_value,
    };
    use jj_server_common::op_store::{Operation, OperationMetadata, View};
    use jj_server_common::workspace::WorkspaceState;

    use crate::hash_utils::{
        compute_git_tree_hash, hash_operation, hash_view, try_compute_git_blob_hash,
    };
    use crate::store::CompositeStore;

    let raw_store = Arc::new(CompositeStore::in_memory());
    raw_store
        .register_project("shared-proj", None)
        .await
        .unwrap();
    let other_actor_repo = "a1b2c3d4_demo_coder-2";
    raw_store
        .register_repo_in_project(other_actor_repo, Some("shared-proj"), None)
        .await
        .unwrap();

    let mut oidc_cfg = OidcAuthConfig::new("https://idp.ate-system.svc", "jj-server");
    oidc_cfg.enforce_actor_repo_suffix = true;
    let auth_cfg = ServerAuthConfig {
        oidc: Some(oidc_cfg),
        ..Default::default()
    };
    let factory = AuthorizedStoreFactory::from_auth_config(raw_store, &auth_cfg);
    assert!(factory.enforce_actor_repo_suffix());

    let actor = CallerIdentity {
        subject: "system:actor:demo:coder-1".to_string(),
        actor_uid: Some("uid-coder-1".to_string()),
        actor_name: Some("coder-1".to_string()),
        atespace: Some("demo".to_string()),
        is_worker_for_actor: false,
        kind: CallerKind::OidcActor,
    };
    let mut actor_req = tonic::Request::new(());
    actor_req.extensions_mut().insert(actor);

    let writer = factory.authorize_write(&actor_req).unwrap();

    // Content-addressed project object writes remain shared across agents in the same project for
    // deduplication, with `put_commit` recording server-verified actor attribution.
    let file_bytes = b"shared project blob".as_slice();
    let file_id = try_compute_git_blob_hash(file_bytes).unwrap();
    writer
        .put_file("shared-proj", &file_id, Bytes::from_static(file_bytes))
        .await
        .expect("OidcActor must be able to write content-addressed files into shared project");

    let symlink_target = "README.md";
    let symlink_id = try_compute_git_blob_hash(symlink_target.as_bytes()).unwrap();
    writer
        .put_symlink("shared-proj", &symlink_id, symlink_target)
        .await
        .expect("OidcActor must be able to write content-addressed symlinks into shared project");

    let tree_entries = vec![TreeEntry {
        name: "hello.txt".to_string(),
        value: Some(TreeValue {
            value: Some(tree_value::Value::File(File {
                id: file_id,
                executable: false,
                copy_id: Vec::new(),
                size_bytes: None,
            })),
        }),
    }];
    let tree_id = compute_git_tree_hash(&tree_entries).unwrap();
    writer
        .put_tree("shared-proj", &tree_id, &tree_entries)
        .await
        .expect("OidcActor must be able to write content-addressed trees into shared project");

    let mut spoofed_external_ids = HashMap::new();
    spoofed_external_ids.insert(
        ACTOR_SUB_EXTERNAL_ID_KEY.to_string(),
        b"spoofed-sub".to_vec(),
    );
    spoofed_external_ids.insert(
        ACTOR_UID_EXTERNAL_ID_KEY.to_string(),
        b"spoofed-uid".to_vec(),
    );
    let mut commit = Commit {
        commit_id: Vec::new(),
        change_id: vec![0x77; jj_server_common::CHANGE_ID_LENGTH],
        parent_commit_ids: vec![jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec()],
        root_tree_id: vec![tree_id],
        description: "shared project commit from coder-1\n".to_string(),
        author: Some(Signature {
            name: "Coder 1".to_string(),
            email: "coder-1@example.com".to_string(),
            timestamp: Some(Timestamp {
                millis_since_epoch: 1_750_000_000_000,
                tz_offset: 0,
            }),
        }),
        committer: Some(Signature {
            name: "Coder 1".to_string(),
            email: "coder-1@example.com".to_string(),
            timestamp: Some(Timestamp {
                millis_since_epoch: 1_750_000_000_000,
                tz_offset: 0,
            }),
        }),
        predecessors: Vec::new(),
        conflict_labels: Vec::new(),
        secure_sig: None,
        raw_git_commit: Vec::new(),
        external_ids: spoofed_external_ids,
    };
    let commit_id = writer
        .put_commit("shared-proj", &mut commit)
        .await
        .expect("OidcActor must be able to write content-addressed commits into shared project");

    let reader = factory.authorize_read(&actor_req);
    let persisted = reader
        .get_commit("shared-proj", &commit_id)
        .await
        .expect("shared project commit must be readable");
    assert_eq!(
        persisted
            .external_ids
            .get(ACTOR_SUB_EXTERNAL_ID_KEY)
            .map(Vec::as_slice),
        Some(b"system:actor:demo:coder-1".as_slice())
    );
    assert_eq!(
        persisted
            .external_ids
            .get(ACTOR_UID_EXTERNAL_ID_KEY)
            .map(Vec::as_slice),
        Some(b"uid-coder-1".as_slice())
    );
    // Reads on another actor's repository in the shared project remain allowed in M1.
    assert!(reader.get_op_heads(other_actor_repo).await.is_ok());

    // Any repository-scoped write against another actor's repo_id in the same shared project
    // must still fail with PermissionDenied.
    let view = View {
        head_ids: vec![commit_id.clone()],
        wc_commit_ids: HashMap::new(),
        local_bookmarks: HashMap::new(),
        remote_bookmarks: HashMap::new(),
    };
    let view_id = hash_view(&view).unwrap();
    let op = Operation {
        view_id: view_id.clone(),
        parents: vec![jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec()],
        metadata: Some(OperationMetadata {
            description: "cross-actor write attempt".to_string(),
            ..Default::default()
        }),
        commit_predecessors: Vec::new(),
        commit_predecessors_set: true,
    };
    let op_id = hash_operation(&op).unwrap();
    let other_ws = WorkspaceState {
        repo_id: other_actor_repo.to_string(),
        user: "coder-1".to_string(),
        workspace_name: "default".to_string(),
        commit_id,
        operation_id: jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec(),
        tree_ids: vec![jj_server_common::EMPTY_TREE_ID_BYTES.to_vec()],
        sparse_patterns: vec![String::new()],
        sparse_patterns_set: true,
        ..Default::default()
    };

    assert_eq!(
        writer
            .register_repo_in_project(other_actor_repo, Some("shared-proj"), None)
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );
    assert_eq!(
        writer
            .delete_repository(other_actor_repo, Some("shared-proj"))
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );
    assert_eq!(
        writer
            .put_view(other_actor_repo, &view_id, &view)
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );
    assert_eq!(
        writer
            .put_operation(other_actor_repo, &op_id, &op)
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );
    assert_eq!(
        writer
            .update_op_heads(
                other_actor_repo,
                &[jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec()],
                &op_id,
            )
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );
    assert_eq!(
        writer
            .publish_operation(
                other_actor_repo,
                &view_id,
                &view,
                &op_id,
                &op,
                &[jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec()],
            )
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );
    assert_eq!(
        writer
            .reconcile_op_heads(other_actor_repo, None, None)
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );
    assert_eq!(
        writer
            .put_workspace_cas_for_project("shared-proj", &other_ws, None)
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );
    assert_eq!(
        writer
            .delete_workspace(other_actor_repo, "default")
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );
}

#[tokio::test]
async fn k8s_tokenreview_negative_caches_invalid_credentials_only_and_never_caches_backend_outages()
{
    use std::collections::HashMap;
    use std::sync::RwLock;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    #[derive(Default)]
    struct MockState {
        outage: AtomicBool,
        requests: AtomicUsize,
        valid_tokens: RwLock<HashMap<String, String>>,
    }

    let state = Arc::new(MockState::default());
    let st_handler = Arc::clone(&state);

    let app = axum::Router::new().route(
        "/apis/authentication.k8s.io/v1/tokenreviews",
        axum::routing::post(move |axum::Json(body): axum::Json<serde_json::Value>| {
            let st = Arc::clone(&st_handler);
            async move {
                st.requests.fetch_add(1, Ordering::SeqCst);
                if st.outage.load(Ordering::SeqCst) {
                    return (
                        axum::http::StatusCode::SERVICE_UNAVAILABLE,
                        axum::Json(serde_json::json!({ "error": "apiserver unavailable" })),
                    );
                }
                let token = body
                    .pointer("/spec/token")
                    .and_then(serde_json::Value::as_str)
                    .unwrap_or_default();
                let label = st.valid_tokens.read().unwrap().get(token).cloned();
                if let Some(label) = label {
                    (
                        axum::http::StatusCode::CREATED,
                        axum::Json(serde_json::json!({
                            "apiVersion": "authentication.k8s.io/v1",
                            "kind": "TokenReview",
                            "status": {
                                "authenticated": true,
                                "audiences": ["jj-server"],
                                "user": {
                                    "username": format!("system:serviceaccount:ns:{label}"),
                                    "uid": format!("uid-{label}")
                                }
                            }
                        })),
                    )
                } else {
                    (
                        axum::http::StatusCode::CREATED,
                        axum::Json(serde_json::json!({
                            "apiVersion": "authentication.k8s.io/v1",
                            "kind": "TokenReview",
                            "status": {
                                "authenticated": false,
                                "error": "invalid token"
                            }
                        })),
                    )
                }
            }
        }),
    );

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let validator = K8sTokenReviewValidator::with_cache_ttls(
        K8sTokenReviewConfig::new(format!("http://{addr}"), "jj-server"),
        Duration::from_secs(30),
        Duration::from_millis(120),
    )
    .unwrap();

    let transiently_invalid_tok = make_test_k8s_sa_jwt("transiently-invalid-tok");
    let outage_tok = make_test_k8s_sa_jwt("outage-tok");
    let always_bad_tok = make_test_k8s_sa_jwt("always-bad");

    // 1. Repeated submissions of an invalid JWT-shaped token hit the negative cache (1 outbound
    //    HTTP request within the TTL window).
    for _ in 0..4 {
        assert!(matches!(
            validator.verify_detailed(&transiently_invalid_tok).await,
            Err(VerifyError::InvalidCredential(_))
        ));
    }
    assert_eq!(
        state.requests.load(Ordering::SeqCst),
        1,
        "repeated invalid token submissions within negative TTL must hit negative cache"
    );

    // 2. After negative TTL expires, a fresh request reaches the backend; if the token is now
    //    valid it succeeds, removes any stale negative entry, and caches positively.
    state.valid_tokens.write().unwrap().insert(
        transiently_invalid_tok.clone(),
        "transiently-invalid-tok".to_string(),
    );
    tokio::time::sleep(Duration::from_millis(150)).await;
    let verified = validator
        .verify_detailed(&transiently_invalid_tok)
        .await
        .expect("token should re-verify and succeed after negative cache TTL expiry");
    assert_eq!(
        verified.identity.subject,
        "system:serviceaccount:ns:transiently-invalid-tok"
    );
    assert_eq!(state.requests.load(Ordering::SeqCst), 2);
    let cached_hit = validator
        .verify_detailed(&transiently_invalid_tok)
        .await
        .expect("fresh valid verification should populate positive cache");
    assert_eq!(cached_hit.identity.subject, verified.identity.subject);
    assert_eq!(state.requests.load(Ordering::SeqCst), 2);

    // 3. Backend outages (HTTP 503 -> VerifyError::Backend) are NEVER cached negatively and
    //    recover immediately on the very next request once the backend returns HTTP 201.
    state
        .valid_tokens
        .write()
        .unwrap()
        .insert(outage_tok.clone(), "outage-tok".to_string());
    state.outage.store(true, Ordering::SeqCst);
    for expected_reqs in [3, 4] {
        assert!(matches!(
            validator.verify_detailed(&outage_tok).await,
            Err(VerifyError::Backend(_))
        ));
        assert_eq!(
            state.requests.load(Ordering::SeqCst),
            expected_reqs,
            "backend 503 outage must never be negatively cached"
        );
    }
    state.outage.store(false, Ordering::SeqCst);
    let recovered = validator
        .verify_detailed(&outage_tok)
        .await
        .expect("valid token must recover immediately after backend outage ends");
    assert_eq!(
        recovered.identity.subject,
        "system:serviceaccount:ns:outage-tok"
    );
    assert_eq!(state.requests.load(Ordering::SeqCst), 5);

    // 4. Extreme negative cache TTL (`Duration::MAX`) must not panic on `Instant` overflow.
    let max_neg = K8sTokenReviewValidator::with_cache_ttls(
        K8sTokenReviewConfig::new(format!("http://{addr}"), "jj-server"),
        Duration::from_secs(30),
        Duration::MAX,
    )
    .unwrap();
    assert!(matches!(
        max_neg.verify_detailed(&always_bad_tok).await,
        Err(VerifyError::InvalidCredential(_))
    ));

    server.abort();
}

#[test]
fn has_compact_jwt_shape_accepts_k8s_jwts_and_rejects_malformed_tokens() {
    let b64 = |bytes: &[u8]| base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(bytes);
    let b64_json = |val: &serde_json::Value| b64(&serde_json::to_vec(val).unwrap());
    let valid_sig = b64(b"signature-bytes-1234567890");

    // Projected Kubernetes SA JWT (no `typ`, array `aud`, nested `kubernetes.io`).
    let projected_sa = format!(
        "{}.{}.{}",
        b64_json(&serde_json::json!({"alg": "RS256", "kid": "k8s-signing-key-1"})),
        b64_json(&serde_json::json!({
            "aud": ["jj-server"],
            "exp": 1_800_000_000u64,
            "iat": 1_700_000_000u64,
            "iss": "https://kubernetes.default.svc.cluster.local",
            "kubernetes.io": {
                "namespace": "default",
                "serviceaccount": {"name": "runner", "uid": "sa-uid-1"}
            },
            "nbf": 1_700_000_000u64,
            "sub": "system:serviceaccount:default:runner"
        })),
        valid_sig
    );
    assert!(has_compact_jwt_shape(&projected_sa));

    // Legacy Kubernetes SA JWT and alternate signing algorithms (with or without `typ`).
    let legacy_sa = format!(
        "{}.{}.{}",
        b64_json(&serde_json::json!({"alg": "ES256", "typ": "JWT"})),
        b64_json(&serde_json::json!({
            "iss": "kubernetes/serviceaccount",
            "kubernetes.io/serviceaccount/namespace": "kube-system",
            "sub": "system:serviceaccount:kube-system:default"
        })),
        valid_sig
    );
    assert!(has_compact_jwt_shape(&legacy_sa));

    // JSON-escaped `alg` key and value remain legal RFC 8259 JSON.
    let escaped_alg = format!(
        "{}.{}.{}",
        b64(br#"{"\u0061lg":"\u0052S256"}"#),
        b64(b"{}"),
        valid_sig
    );
    assert!(has_compact_jwt_shape(&escaped_alg));

    let valid_hdr = b64_json(&serde_json::json!({"alg": "RS256"}));
    let valid_payload = b64_json(&serde_json::json!({"sub": "sa"}));
    let padded_hdr = base64::engine::general_purpose::URL_SAFE.encode(br#"{"alg":"RS256"} "#);
    assert!(padded_hdr.ends_with('='));

    let oversized = format!(
        "{}.{}.{}",
        valid_hdr,
        valid_payload,
        "A".repeat(MAX_AUTH_TOKEN_BYTES)
    );
    let unclosed_nested_payload = b64(format!("{}{}", r#"{"a":"#.repeat(200), "1").as_bytes());
    let truncated_object_payload = b64(br#"{"sub":"sa""#);

    for bad in [
        "".to_string(),
        "junk-0".to_string(),
        "not-a-jwt".to_string(),
        "a.b".to_string(),
        "a.b.c.d".to_string(),
        "..".to_string(),
        format!(".{valid_payload}.{valid_sig}"),
        format!("{valid_hdr}..{valid_sig}"),
        format!("{valid_hdr}.{valid_payload}."),
        // Non-base64url chars, `=` padding, impossible len % 4 == 1, non-zero trailing bits.
        format!("{padded_hdr}.{valid_payload}.{valid_sig}"),
        format!("{valid_hdr}.{valid_payload}.sig+with/std"),
        format!("{valid_hdr}.{valid_payload}.a"),
        format!("{valid_hdr}.{valid_payload}.AB"),
        // Non-JSON or non-object header/payload (including tuple-array `["RS256"]` and `[]`).
        format!("{}.{valid_payload}.{valid_sig}", b64(b"not-json")),
        format!("{}.{valid_payload}.{valid_sig}", b64(br#"["RS256"]"#)),
        format!("{}.{valid_payload}.{valid_sig}", b64(br#""RS256""#)),
        format!("{}.{valid_payload}.{valid_sig}", b64(br#"{"typ":"JWT"}"#)),
        format!("{}.{valid_payload}.{valid_sig}", b64(br#"{"alg":256}"#)),
        format!("{}.{valid_payload}.{valid_sig}", b64(br#"{"alg":""}"#)),
        format!("{}.{valid_payload}.{valid_sig}", b64(br#"{"alg":"   "}"#)),
        format!(
            "{}.{valid_payload}.{valid_sig}",
            b64(br#"{"alg":"RS\n256"}"#)
        ),
        format!("{}.{valid_payload}.{valid_sig}", b64(br#"{"alg":"none"}"#)),
        format!("{}.{valid_payload}.{valid_sig}", b64(br#"{"alg":"NONE"}"#)),
        format!("{}.{valid_payload}.{valid_sig}", b64(br#"{"alg":"None"}"#)),
        format!(
            "{}.{valid_payload}.{valid_sig}",
            b64(br#"{"alg":"RS256","alg":"RS256"}"#)
        ),
        format!(
            "{}.{valid_payload}.{valid_sig}",
            b64(br#"{"alg":"RS256"}junk"#)
        ),
        format!("{valid_hdr}.{}.{valid_sig}", b64(b"not-json")),
        format!("{valid_hdr}.{}.{valid_sig}", b64(b"[]")),
        format!("{valid_hdr}.{}.{valid_sig}", b64(br#"["sub"]"#)),
        format!("{valid_hdr}.{}.{valid_sig}", b64(b"123")),
        format!("{valid_hdr}.{}.{valid_sig}", b64(b"{}extra")),
        format!("{valid_hdr}.{truncated_object_payload}.{valid_sig}"),
        format!("{valid_hdr}.{unclosed_nested_payload}.{valid_sig}"),
        oversized,
    ] {
        assert!(
            !has_compact_jwt_shape(&bad),
            "expected compact JWT pre-filter to reject {bad:?}"
        );
    }
}

#[tokio::test]
async fn k8s_tokenreview_prefilter_blocks_320_distinct_junk_tokens_without_starving_valid_sa_token()
{
    use std::sync::atomic::{AtomicUsize, Ordering};

    let valid_sa_jwt = make_test_k8s_sa_jwt("valid-runner");
    let rejected_sa_jwt = make_test_k8s_sa_jwt("revoked-runner");
    let expected_valid = valid_sa_jwt.clone();
    let requests = Arc::new(AtomicUsize::new(0));
    let req_counter = Arc::clone(&requests);

    let app = axum::Router::new().route(
        "/apis/authentication.k8s.io/v1/tokenreviews",
        axum::routing::post(move |axum::Json(body): axum::Json<serde_json::Value>| {
            let counter = Arc::clone(&req_counter);
            let expected = expected_valid.clone();
            async move {
                counter.fetch_add(1, Ordering::SeqCst);
                tokio::time::sleep(Duration::from_millis(40)).await;
                let token = body
                    .pointer("/spec/token")
                    .and_then(serde_json::Value::as_str)
                    .unwrap_or_default();
                if token == expected {
                    (
                        axum::http::StatusCode::CREATED,
                        axum::Json(serde_json::json!({
                            "apiVersion": "authentication.k8s.io/v1",
                            "kind": "TokenReview",
                            "status": {
                                "authenticated": true,
                                "audiences": ["jj-server"],
                                "user": {
                                    "username": "system:serviceaccount:ci:valid-runner",
                                    "uid": "sa-uid-valid"
                                }
                            }
                        })),
                    )
                } else {
                    (
                        axum::http::StatusCode::CREATED,
                        axum::Json(serde_json::json!({
                            "apiVersion": "authentication.k8s.io/v1",
                            "kind": "TokenReview",
                            "status": {
                                "authenticated": false,
                                "error": "invalid token"
                            }
                        })),
                    )
                }
            }
        }),
    );

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    // Use production-default limits (256 in-flight slots, 32 concurrent) to mirror the 320-token
    // distinct junk flood scenario directly.
    let validator = Arc::new(
        K8sTokenReviewValidator::new(K8sTokenReviewConfig::new(
            format!("http://{addr}"),
            "jj-server",
        ))
        .unwrap(),
    );

    let alg_none_hdr =
        base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(br#"{"alg":"none","typ":"JWT"}"#);
    let junk_tokens: Vec<String> = (0..320usize)
        .map(|i| match i % 4 {
            0 => format!("junk-token-{i}"),
            1 => format!("part1-{i}.part2-{i}"),
            2 => format!("notb64!-{i}.payload-{i}.sig-{i}"),
            _ => {
                let payload = base64::engine::general_purpose::URL_SAFE_NO_PAD
                    .encode(format!(r#"{{"sub":"junk-{i}"}}"#).as_bytes());
                format!("{alg_none_hdr}.{payload}.c2ln")
            }
        })
        .collect();

    // Launch all 320 distinct junk tokens concurrently alongside the valid ServiceAccount JWT.
    let mut junk_handles = Vec::with_capacity(junk_tokens.len());
    for junk in junk_tokens {
        let v = Arc::clone(&validator);
        junk_handles.push(tokio::spawn(async move { v.verify_detailed(&junk).await }));
    }
    let valid_handle = tokio::spawn({
        let v = Arc::clone(&validator);
        let tok = valid_sa_jwt.clone();
        async move { v.verify_detailed(&tok).await }
    });

    for (idx, handle) in junk_handles.into_iter().enumerate() {
        let res = handle.await.unwrap();
        assert!(
            matches!(res, Err(VerifyError::InvalidCredential(_))),
            "junk token {idx} must be rejected locally as InvalidCredential, got {res:?}"
        );
    }

    let valid_res = valid_handle
        .await
        .unwrap()
        .expect("valid ServiceAccount JWT must succeed without UNAVAILABLE during 320-junk flood");
    assert_eq!(
        valid_res.identity.subject,
        "system:serviceaccount:ci:valid-runner"
    );
    assert_eq!(
        valid_res.identity.actor_uid.as_deref(),
        Some("sa-uid-valid")
    );
    assert_eq!(
        requests.load(Ordering::SeqCst),
        1,
        "only the 1 valid ServiceAccount JWT should reach the TokenReview API; 0 junk tokens may consume slots"
    );
    assert_eq!(validator.in_flight_len(), 0);

    // Pre-filtered junk tokens must also bypass the negative cache completely so a junk flood
    // exceeding negative cache capacity (4,096) cannot evict legitimately cached rejections.
    assert!(matches!(
        validator.verify_detailed(&rejected_sa_jwt).await,
        Err(VerifyError::InvalidCredential(_))
    ));
    assert_eq!(requests.load(Ordering::SeqCst), 2);

    for i in 0..5_000usize {
        assert!(matches!(
            validator.verify_detailed(&format!("flood-junk-{i}")).await,
            Err(VerifyError::InvalidCredential(_))
        ));
    }
    assert!(matches!(
        validator.verify_detailed(&rejected_sa_jwt).await,
        Err(VerifyError::InvalidCredential(_))
    ));
    assert_eq!(
        requests.load(Ordering::SeqCst),
        2,
        "5,000 pre-filtered junk tokens must not reach TokenReview or evict negative cache entries"
    );

    server.abort();
}

#[test]
fn unverified_issuer_matches_normalizes_scheme_host_case_and_trailing_slash() {
    let b64 = |val: &serde_json::Value| {
        base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(serde_json::to_vec(val).unwrap())
    };
    let make_tok = |iss: &str| {
        format!(
            "{}.{}.dummysig",
            b64(&serde_json::json!({"alg": "ES256", "typ": "JWT"})),
            b64(&serde_json::json!({
                "iss": iss,
                "aud": "jj-server",
                "sub": "actor-1",
                "exp": 4_000_000_000u64,
            }))
        )
    };

    let bare_validator =
        OidcValidator::new(OidcAuthConfig::new("https://idp.example.com", "jj-server")).unwrap();
    for matching in [
        "https://idp.example.com",
        "https://idp.example.com/",
        "https://idp.example.com///",
        "HTTPS://idp.example.com",
        "https://IDP.Example.COM",
        "HTTPS://IDP.Example.COM/",
        "https://idp.example.com:443/",
    ] {
        assert!(
            bare_validator.unverified_issuer_matches(&make_tok(matching)),
            "expected routing match for {matching:?}"
        );
    }
    for non_matching in [
        "http://idp.example.com",
        "https://idp.example.com:8443",
        "https://other.example.com",
        "https://idp.example.com/tenant",
        "kubernetes/serviceaccount",
    ] {
        assert!(
            !bare_validator.unverified_issuer_matches(&make_tok(non_matching)),
            "expected no routing match for {non_matching:?}"
        );
    }

    // Configured issuer with trailing slash and path still matches bare or trailing-slash token
    // `iss` while keeping path segments case-sensitive.
    let path_validator = OidcValidator::new(OidcAuthConfig::new(
        "https://IDP.Example.COM/Tenant/",
        "jj-server",
    ))
    .unwrap();
    for matching in [
        "https://idp.example.com/Tenant",
        "https://idp.example.com/Tenant/",
        "HTTPS://IDP.EXAMPLE.COM/Tenant",
    ] {
        assert!(
            path_validator.unverified_issuer_matches(&make_tok(matching)),
            "expected path routing match for {matching:?}"
        );
    }
    assert!(
        !path_validator.unverified_issuer_matches(&make_tok("https://idp.example.com/tenant")),
        "path case difference must not match"
    );
}

#[tokio::test]
async fn oidc_verify_detailed_still_rejects_trailing_slash_and_host_case_variants_without_network()
{
    // Unreachable loopback listener guarantees `verify_detailed` fails locally on exact `iss`
    // without touching the network (otherwise it would return `VerifyError::Backend`).
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    drop(listener);
    let issuer = format!("http://{addr}");

    let validator = OidcValidator::new(OidcAuthConfig::new(&issuer, "jj-server")).unwrap();
    let b64 = |val: &serde_json::Value| {
        base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(serde_json::to_vec(val).unwrap())
    };
    for variant in [
        format!("{issuer}/"),
        format!("HTTP://{addr}"),
        format!("HTTP://{addr}/"),
    ] {
        let tok = format!(
            "{}.{}.dummysig",
            b64(&serde_json::json!({"alg": "ES256", "typ": "JWT"})),
            b64(&serde_json::json!({
                "iss": variant,
                "aud": "jj-server",
                "sub": "actor-1",
                "exp": 4_000_000_000u64,
            }))
        );
        assert!(
            validator.unverified_issuer_matches(&tok),
            "routing must still pin {variant:?} to OIDC"
        );
        assert!(
            matches!(
                validator.verify_detailed(&tok).await,
                Err(VerifyError::InvalidCredential(_))
            ),
            "strict verification must reject {variant:?} as InvalidCredential without hitting IDP"
        );
    }
}

#[tokio::test]
async fn oidc_expired_ttl_failed_refresh_serves_stale_within_max_stale_age_and_fails_closed_after()
{
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::time::{SystemTime, UNIX_EPOCH};

    use aws_lc_rs::rand::SystemRandom;
    use aws_lc_rs::signature::{ECDSA_P256_SHA256_FIXED_SIGNING, EcdsaKeyPair};
    use jsonwebtoken::jwk::PublicKeyUse;
    use jsonwebtoken::{EncodingKey, Header};

    let _ = jsonwebtoken::crypto::aws_lc::DEFAULT_PROVIDER.install_default();
    let make_es256 = |kid: &str| {
        let rng = SystemRandom::new();
        let pkcs8 = EcdsaKeyPair::generate_pkcs8(&ECDSA_P256_SHA256_FIXED_SIGNING, &rng).unwrap();
        let enc = EncodingKey::from_ec_der(pkcs8.as_ref());
        let mut jwk = Jwk::from_encoding_key(&enc, Algorithm::ES256).unwrap();
        jwk.common.key_id = Some(kid.to_string());
        jwk.common.public_key_use = Some(PublicKeyUse::Signature);
        (enc, jwk)
    };
    let (enc_cached, jwk_cached) = make_es256("stale-k1");
    let (enc_unknown, _jwk_unknown) = make_es256("stale-k2");

    struct MockIdpState {
        outage: AtomicBool,
        jwks_fetches: AtomicUsize,
        jwks: JwkSet,
    }

    let state = Arc::new(MockIdpState {
        outage: AtomicBool::new(false),
        jwks_fetches: AtomicUsize::new(0),
        jwks: JwkSet {
            keys: vec![jwk_cached],
        },
    });
    let st_jwks = Arc::clone(&state);
    let app = axum::Router::new().route(
        "/jwks.json",
        axum::routing::get(move || {
            let st = Arc::clone(&st_jwks);
            async move {
                st.jwks_fetches.fetch_add(1, Ordering::SeqCst);
                if st.outage.load(Ordering::SeqCst) {
                    return (
                        axum::http::StatusCode::SERVICE_UNAVAILABLE,
                        axum::Json(serde_json::json!({ "error": "idp outage" })),
                    );
                }
                (
                    axum::http::StatusCode::OK,
                    axum::Json(serde_json::to_value(&st.jwks).unwrap()),
                )
            }
        }),
    );

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let issuer = format!("http://{addr}");
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let mut cfg = OidcAuthConfig::new(&issuer, "jj-server");
    cfg.jwks_uri = Some(format!("{issuer}/jwks.json"));
    let validator = OidcValidator::with_cache_timings(
        cfg,
        Duration::from_millis(60),
        Duration::from_millis(90),
    )
    .unwrap()
    .with_jwks_max_stale_age(Duration::from_millis(240));

    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs();
    let sign = |enc: &EncodingKey, kid: &str, sub: &str| {
        let mut hdr = Header::new(Algorithm::ES256);
        hdr.kid = Some(kid.to_string());
        jsonwebtoken::encode(
            &hdr,
            &serde_json::json!({
                "iss": issuer,
                "aud": "jj-server",
                "sub": sub,
                "exp": now + 600,
            }),
            enc,
        )
        .unwrap()
    };
    let valid_jwt = sign(&enc_cached, "stale-k1", "stale-actor");
    let unknown_kid_jwt = sign(&enc_unknown, "stale-k2", "rotated-actor");

    // 1. Warm the JWKS cache.
    let warm = validator
        .verify_detailed(&valid_jwt)
        .await
        .expect("initial JWKS load should succeed");
    assert_eq!(warm.identity.subject, "stale-actor");
    assert_eq!(state.jwks_fetches.load(Ordering::SeqCst), 1);

    // 2. Expire `jwks_ttl` (60ms) while remaining well inside `jwks_max_stale_age` (240ms), and
    //    take the IDP down. Refresh fails, serves stale cached keys, and cooldown calls keep
    //    succeeding without hitting the IDP again.
    tokio::time::sleep(Duration::from_millis(80)).await;
    state.outage.store(true, Ordering::SeqCst);

    let stale_first = validator
        .verify_detailed(&valid_jwt)
        .await
        .expect("expired-TTL refresh failure within jwks_max_stale_age must serve stale keys");
    assert_eq!(stale_first.identity.subject, "stale-actor");
    assert_eq!(state.jwks_fetches.load(Ordering::SeqCst), 2);

    for _ in 0..3 {
        let stale_cooldown = validator
            .verify_detailed(&valid_jwt)
            .await
            .expect("cooldown call within jwks_max_stale_age must keep serving stale keys");
        assert_eq!(stale_cooldown.identity.subject, "stale-actor");
    }
    // Unknown `kid` during stale fallback must NOT re-hit the downed IDP and must report
    // `VerifyError::Backend` (not `InvalidCredential`).
    assert!(matches!(
        validator.verify_detailed(&unknown_kid_jwt).await,
        Err(VerifyError::Backend(_))
    ));
    assert_eq!(
        state.jwks_fetches.load(Ordering::SeqCst),
        2,
        "stale fallback and cooldown must not re-hit the downed IDP"
    );

    // 3. Wait past `jwks_max_stale_age` (240ms from initial fetch): verification must now fail
    //    closed with `VerifyError::Backend` while IDP remains down.
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(matches!(
        validator.verify_detailed(&valid_jwt).await,
        Err(VerifyError::Backend(_))
    ));
    assert_eq!(state.jwks_fetches.load(Ordering::SeqCst), 3);

    // 4. Recover IDP and wait past `refresh_cooldown`; verification recovers cleanly.
    state.outage.store(false, Ordering::SeqCst);
    tokio::time::sleep(Duration::from_millis(110)).await;
    let recovered = validator
        .verify_detailed(&valid_jwt)
        .await
        .expect("verification should recover once IDP is healthy again");
    assert_eq!(recovered.identity.subject, "stale-actor");
    assert_eq!(state.jwks_fetches.load(Ordering::SeqCst), 4);

    server.abort();
}

#[test]
fn extract_jwt_exp_handles_numeric_missing_and_opaque_tokens() {
    let b64 = |bytes: &[u8]| base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(bytes);
    let hdr = b64(br#"{"alg":"RS256"}"#);
    let sig = b64(b"sig");

    assert_eq!(extract_jwt_exp("opaque-non-jwt-token"), None);
    assert_eq!(extract_jwt_exp("a.b"), None);
    assert_eq!(
        extract_jwt_exp(&format!("{hdr}.{}.{sig}", b64(br#"{"sub":"sa"}"#))),
        None
    );
    assert_eq!(
        extract_jwt_exp(&format!(
            "{hdr}.{}.{sig}",
            b64(br#"{"sub":"sa","exp":1800000000}"#)
        )),
        Some(1_800_000_000)
    );
    assert_eq!(
        extract_jwt_exp(&format!(
            "{hdr}.{}.{sig}",
            b64(br#"{"sub":"sa","exp":1800000000.9}"#)
        )),
        Some(1_800_000_000)
    );
    assert_eq!(
        extract_jwt_exp(&format!("{hdr}.{}.{sig}", b64(br#"{"sub":"sa","exp":-5}"#))),
        Some(0)
    );
    assert_eq!(
        extract_jwt_exp(&format!(
            "{hdr}.{}.{sig}",
            b64(br#"{"sub":"sa","exp":"not-a-number"}"#)
        )),
        None
    );
}

#[tokio::test]
async fn k8s_tokenreview_positive_cache_caps_ttl_by_jwt_exp_and_skips_expired_exp() {
    use std::collections::HashSet;
    use std::sync::RwLock;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::{SystemTime, UNIX_EPOCH};

    let make_jwt_with_exp = |label: &str, exp: u64| {
        let b64 = |val: &serde_json::Value| {
            base64::engine::general_purpose::URL_SAFE_NO_PAD
                .encode(serde_json::to_vec(val).unwrap())
        };
        let header = b64(&serde_json::json!({"alg": "RS256", "kid": "k8s-exp-key"}));
        let payload = b64(&serde_json::json!({
            "iss": "https://kubernetes.default.svc.cluster.local",
            "aud": ["jj-server"],
            "sub": format!("system:serviceaccount:ns:{label}"),
            "exp": exp,
            "jti": label,
        }));
        let sig = base64::engine::general_purpose::URL_SAFE_NO_PAD
            .encode(format!("sig-{label}").as_bytes());
        format!("{header}.{payload}.{sig}")
    };

    struct MockState {
        requests: AtomicUsize,
        accepted: RwLock<HashSet<String>>,
    }

    let now_unix = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs();
    let short_exp_tok = make_jwt_with_exp("short-exp", now_unix + 2);
    let past_exp_tok = make_jwt_with_exp("past-exp", now_unix.saturating_sub(1));

    let state = Arc::new(MockState {
        requests: AtomicUsize::new(0),
        accepted: RwLock::new(
            [short_exp_tok.clone(), past_exp_tok.clone()]
                .into_iter()
                .collect(),
        ),
    });
    let st_handler = Arc::clone(&state);
    let app = axum::Router::new().route(
        "/apis/authentication.k8s.io/v1/tokenreviews",
        axum::routing::post(move |axum::Json(body): axum::Json<serde_json::Value>| {
            let st = Arc::clone(&st_handler);
            async move {
                st.requests.fetch_add(1, Ordering::SeqCst);
                let token = body
                    .pointer("/spec/token")
                    .and_then(serde_json::Value::as_str)
                    .unwrap_or_default();
                if st.accepted.read().unwrap().contains(token) {
                    (
                        axum::http::StatusCode::CREATED,
                        axum::Json(serde_json::json!({
                            "apiVersion": "authentication.k8s.io/v1",
                            "kind": "TokenReview",
                            "status": {
                                "authenticated": true,
                                "audiences": ["jj-server"],
                                "user": {
                                    "username": "system:serviceaccount:ns:exp-runner",
                                    "uid": "uid-exp"
                                }
                            }
                        })),
                    )
                } else {
                    (
                        axum::http::StatusCode::CREATED,
                        axum::Json(serde_json::json!({
                            "apiVersion": "authentication.k8s.io/v1",
                            "kind": "TokenReview",
                            "status": {
                                "authenticated": false,
                                "error": "token expired"
                            }
                        })),
                    )
                }
            }
        }),
    );

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    // Long positive cache TTL (30s) so only JWT `exp` can bound caching of `short_exp_tok`.
    let validator = K8sTokenReviewValidator::with_cache_ttl(
        K8sTokenReviewConfig::new(format!("http://{addr}"), "jj-server"),
        Duration::from_secs(30),
    )
    .unwrap();

    // 1. Short-lived JWT (`exp` ~1-2s ahead) gets a capped `valid_until` strictly below 30s,
    //    serves from cache before `exp`, and re-checks upstream once `exp` passes.
    let first = validator
        .verify_detailed(&short_exp_tok)
        .await
        .expect("short_exp_tok should initially verify");
    assert!(first.stable_caller_key.is_some());
    let valid_until = first
        .valid_until
        .expect("unexpired JWT should populate positive cache");
    let remaining = valid_until.saturating_duration_since(Instant::now());
    assert!(
        remaining <= Duration::from_secs(2),
        "positive cache expiry must be capped to JWT exp (remaining={remaining:?})"
    );
    assert_eq!(state.requests.load(Ordering::SeqCst), 1);

    // Immediate second call hits positive cache.
    let cached = validator
        .verify_detailed(&short_exp_tok)
        .await
        .expect("call before exp should hit positive cache");
    assert_eq!(cached.identity.subject, first.identity.subject);
    assert_eq!(cached.stable_caller_key, first.stable_caller_key);
    assert_eq!(state.requests.load(Ordering::SeqCst), 1);

    // Wait past `valid_until` (JWT `exp`), reject upstream, and verify TokenReview is re-queried
    // long before the 30s `cache_ttl` elapses.
    state.accepted.write().unwrap().remove(&short_exp_tok);
    tokio::time::sleep(
        valid_until.saturating_duration_since(Instant::now()) + Duration::from_millis(40),
    )
    .await;
    assert!(matches!(
        validator.verify_detailed(&short_exp_tok).await,
        Err(VerifyError::InvalidCredential(_))
    ));
    assert_eq!(
        state.requests.load(Ordering::SeqCst),
        2,
        "expired JWT must bypass positive cache and re-check upstream after exp"
    );

    // 2. JWT with `exp <= now_unix` returns live TokenReview success with `valid_until = None`
    //    and skips inserting into the positive cache so the next call re-checks upstream.
    let leeway_ok = validator
        .verify_detailed(&past_exp_tok)
        .await
        .expect("live TokenReview success must be honored for current RPC");
    assert_eq!(leeway_ok.valid_until, None);
    assert_eq!(state.requests.load(Ordering::SeqCst), 3);

    let leeway_second = validator
        .verify_detailed(&past_exp_tok)
        .await
        .expect("second call should re-query TokenReview without caching");
    assert_eq!(leeway_second.valid_until, None);
    assert_eq!(
        state.requests.load(Ordering::SeqCst),
        4,
        "JWT with exp <= now_unix must never be inserted into positive cache"
    );

    server.abort();
}

#[tokio::test]
async fn oidc_jwks_deadline_exceeded_does_not_poison_initial_or_forced_refresh_cooldowns() {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::time::{SystemTime, UNIX_EPOCH};

    use aws_lc_rs::rand::SystemRandom;
    use aws_lc_rs::signature::{ECDSA_P256_SHA256_FIXED_SIGNING, EcdsaKeyPair};
    use jsonwebtoken::jwk::PublicKeyUse;
    use jsonwebtoken::{EncodingKey, Header};

    let _ = jsonwebtoken::crypto::aws_lc::DEFAULT_PROVIDER.install_default();
    let gen_es256 = |kid: &str| {
        let rng = SystemRandom::new();
        let pkcs8 = EcdsaKeyPair::generate_pkcs8(&ECDSA_P256_SHA256_FIXED_SIGNING, &rng).unwrap();
        let encoding_key = EncodingKey::from_ec_der(pkcs8.as_ref());
        let mut jwk = Jwk::from_encoding_key(&encoding_key, Algorithm::ES256).unwrap();
        jwk.common.key_id = Some(kid.to_string());
        jwk.common.public_key_use = Some(PublicKeyUse::Signature);
        (encoding_key, jwk)
    };

    let (enc_k1, jwk_k1) = gen_es256("k1");
    let (enc_k2, jwk_k2) = gen_es256("k2");

    let jwks_state = Arc::new(std::sync::Mutex::new(JwkSet {
        keys: vec![jwk_k1.clone()],
    }));
    let stall_jwks = Arc::new(AtomicBool::new(true));
    let jwks_requests = Arc::new(AtomicUsize::new(0));

    let jwks_c = Arc::clone(&jwks_state);
    let stall_c = Arc::clone(&stall_jwks);
    let reqs_c = Arc::clone(&jwks_requests);
    let app = axum::Router::new().route(
        "/jwks.json",
        axum::routing::get(move || {
            let jwks = Arc::clone(&jwks_c);
            let stall = Arc::clone(&stall_c);
            let reqs = Arc::clone(&reqs_c);
            async move {
                reqs.fetch_add(1, Ordering::SeqCst);
                if stall.load(Ordering::SeqCst) {
                    tokio::time::sleep(Duration::from_secs(5)).await;
                }
                let snapshot = jwks.lock().unwrap().clone();
                axum::Json(snapshot)
            }
        }),
    );

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let issuer = format!("http://{addr}");
    let mut cfg = OidcAuthConfig::new(&issuer, "jj-server");
    cfg.jwks_uri = Some(format!("{issuer}/jwks.json"));
    // Long 60s cooldown so poisoning either cooldown timestamp would immediately fail the next call.
    let validator =
        OidcValidator::with_cache_timings(cfg, Duration::from_secs(60), Duration::from_secs(60))
            .unwrap();

    let exp = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs()
        + 600;
    let claims = serde_json::json!({
        "iss": issuer,
        "aud": "jj-server",
        "sub": "actor-1",
        "exp": exp,
    });
    let mut h1 = Header::new(Algorithm::ES256);
    h1.kid = Some("k1".to_string());
    let token_k1 = jsonwebtoken::encode(&h1, &claims, &enc_k1).unwrap();
    let mut h2 = Header::new(Algorithm::ES256);
    h2.kid = Some("k2".to_string());
    let token_k2 = jsonwebtoken::encode(&h2, &claims, &enc_k2).unwrap();

    // 1. Initial JWKS fetch hitting a tight caller deadline must NOT poison
    // `last_initial_fetch_failure`.
    let initial_err = crate::resilience::with_rpc_deadline(
        Some(std::time::Instant::now() + Duration::from_millis(200)),
        validator.verify_detailed(&token_k1),
    )
    .await
    .unwrap_err();
    assert!(
        matches!(initial_err, VerifyError::DeadlineExceeded(_)),
        "expected DeadlineExceeded on stalled initial fetch, got {initial_err:?}"
    );
    assert_eq!(jwks_requests.load(Ordering::SeqCst), 1);

    stall_jwks.store(false, Ordering::SeqCst);
    let id1 = validator
        .verify_detailed(&token_k1)
        .await
        .expect("initial fetch must not be blocked by cooldown after DeadlineExceeded");
    assert_eq!(id1.identity.subject, "actor-1");
    assert_eq!(jwks_requests.load(Ordering::SeqCst), 2);

    // 2. Miss-triggered forced JWKS refresh hitting a tight caller deadline must NOT poison
    // `last_forced_refresh`.
    jwks_state.lock().unwrap().keys = vec![jwk_k1, jwk_k2];
    stall_jwks.store(true, Ordering::SeqCst);
    let refresh_err = crate::resilience::with_rpc_deadline(
        Some(std::time::Instant::now() + Duration::from_millis(200)),
        validator.verify_detailed(&token_k2),
    )
    .await
    .unwrap_err();
    assert!(
        matches!(refresh_err, VerifyError::DeadlineExceeded(_)),
        "expected DeadlineExceeded on stalled forced refresh, got {refresh_err:?}"
    );
    assert_eq!(jwks_requests.load(Ordering::SeqCst), 3);

    stall_jwks.store(false, Ordering::SeqCst);
    let id2 = validator
        .verify_detailed(&token_k2)
        .await
        .expect("forced refresh must not be blocked by cooldown after DeadlineExceeded");
    assert_eq!(id2.identity.subject, "actor-1");
    assert_eq!(jwks_requests.load(Ordering::SeqCst), 4);

    server.abort();
}

#[tokio::test]
async fn k8s_tokenreview_leader_deadline_exceeded_promotes_coalesced_waiter() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    let first_req_started = Arc::new(tokio::sync::Notify::new());
    let (release_first_tx, release_first_rx) = tokio::sync::watch::channel(false);
    let requests = Arc::new(AtomicUsize::new(0));

    let started_c = Arc::clone(&first_req_started);
    let reqs_c = Arc::clone(&requests);
    let app = axum::Router::new().route(
        "/apis/authentication.k8s.io/v1/tokenreviews",
        axum::routing::post(move || {
            let started = Arc::clone(&started_c);
            let reqs = Arc::clone(&reqs_c);
            let mut release_rx = release_first_rx.clone();
            async move {
                let attempt = reqs.fetch_add(1, Ordering::SeqCst) + 1;
                if attempt == 1 {
                    started.notify_one();
                    let _ = release_rx.wait_for(|&open| open).await;
                }
                (
                    axum::http::StatusCode::CREATED,
                    axum::Json(serde_json::json!({
                        "apiVersion": "authentication.k8s.io/v1",
                        "kind": "TokenReview",
                        "status": {
                            "authenticated": true,
                            "audiences": ["jj-server"],
                            "user": {
                                "username": "system:serviceaccount:ns:promoted-sa",
                                "uid": "sa-uid-promoted"
                            }
                        }
                    })),
                )
            }
        }),
    );

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let validator = Arc::new(
        K8sTokenReviewValidator::with_cache_ttl(
            K8sTokenReviewConfig::new(format!("http://{addr}"), "jj-server"),
            Duration::from_secs(30),
        )
        .unwrap(),
    );

    // Case 1: Leader hits a tight local deadline during outbound TokenReview HTTP call; it must
    // drop its guard without publishing DeadlineExceeded so a coalesced waiter promotes a new
    // leader and succeeds.
    let coalesced_token = make_test_k8s_sa_jwt("coalesced-token");
    let leader = tokio::spawn({
        let v = Arc::clone(&validator);
        let token = coalesced_token.clone();
        async move {
            crate::resilience::with_rpc_deadline(
                Some(std::time::Instant::now() + Duration::from_millis(250)),
                v.verify_detailed(&token),
            )
            .await
        }
    });
    tokio::time::timeout(Duration::from_secs(2), first_req_started.notified())
        .await
        .expect("leader should initiate first TokenReview request");

    let waiter = tokio::spawn({
        let v = Arc::clone(&validator);
        let token = coalesced_token.clone();
        async move {
            crate::resilience::with_rpc_deadline(
                Some(std::time::Instant::now() + Duration::from_secs(5)),
                v.verify_detailed(&token),
            )
            .await
        }
    });
    // Wait briefly to confirm the waiter coalesced onto the leader rather than sending a second
    // concurrent request immediately.
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert_eq!(requests.load(Ordering::SeqCst), 1);

    let (leader_res, waiter_res) = tokio::join!(leader, waiter);
    assert!(
        matches!(leader_res.unwrap(), Err(VerifyError::DeadlineExceeded(_))),
        "tight leader must fail with DeadlineExceeded"
    );
    let waiter_id = waiter_res
        .unwrap()
        .expect("coalesced waiter with longer budget must promote and succeed");
    assert_eq!(
        waiter_id.identity.subject,
        "system:serviceaccount:ns:promoted-sa"
    );
    assert_eq!(requests.load(Ordering::SeqCst), 2);
    assert_eq!(validator.in_flight_len(), 0);

    // Case 2: Leader hits a tight local deadline waiting for a concurrency permit; coalesced
    // waiter with a longer budget promotes once the permit frees and succeeds.
    let _ = release_first_tx.send(false);
    requests.store(0, Ordering::SeqCst);
    let limited_validator = Arc::new(
        K8sTokenReviewValidator::with_limits_for_test(
            K8sTokenReviewConfig::new(format!("http://{addr}"), "jj-server"),
            Duration::from_secs(30),
            1,
            4,
            Duration::from_secs(5),
        )
        .unwrap(),
    );

    let occupy_token = make_test_k8s_sa_jwt("occupy-token");
    let queued_shared_token = make_test_k8s_sa_jwt("queued-shared-token");

    let occupier = tokio::spawn({
        let v = Arc::clone(&limited_validator);
        let token = occupy_token.clone();
        async move { v.verify_detailed(&token).await }
    });
    tokio::time::timeout(Duration::from_secs(2), first_req_started.notified())
        .await
        .expect("occupier should hold the single concurrency permit");

    let queued_leader = tokio::spawn({
        let v = Arc::clone(&limited_validator);
        let token = queued_shared_token.clone();
        async move {
            crate::resilience::with_rpc_deadline(
                Some(std::time::Instant::now() + Duration::from_millis(200)),
                v.verify_detailed(&token),
            )
            .await
        }
    });
    let wait_deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while limited_validator.in_flight_len() < 2 {
        assert!(tokio::time::Instant::now() < wait_deadline);
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    let queued_waiter = tokio::spawn({
        let v = Arc::clone(&limited_validator);
        let token = queued_shared_token.clone();
        async move {
            crate::resilience::with_rpc_deadline(
                Some(std::time::Instant::now() + Duration::from_secs(5)),
                v.verify_detailed(&token),
            )
            .await
        }
    });
    // Let `queued_waiter` coalesce onto `queued_leader`'s watch channel before the leader's
    // 200ms deadline elapses.
    tokio::time::sleep(Duration::from_millis(20)).await;

    assert!(matches!(
        queued_leader.await.unwrap(),
        Err(VerifyError::DeadlineExceeded(_))
    ));
    let _ = release_first_tx.send(true);
    let occupier_id = occupier.await.unwrap().expect("occupier should succeed");
    assert_eq!(
        occupier_id.identity.subject,
        "system:serviceaccount:ns:promoted-sa"
    );
    let promoted_id = queued_waiter
        .await
        .unwrap()
        .expect("queued waiter must promote after leader's permit wait hits DeadlineExceeded");
    assert_eq!(
        promoted_id.identity.subject,
        "system:serviceaccount:ns:promoted-sa"
    );
    assert_eq!(limited_validator.in_flight_len(), 0);

    server.abort();
}

#[test]
fn normalize_allowed_service_account_validates_short_and_canonical_forms() {
    assert_eq!(
        normalize_allowed_service_account("local/console").unwrap(),
        "system:serviceaccount:local:console"
    );
    assert_eq!(
        normalize_allowed_service_account("  prod-ns/my-sa  ").unwrap(),
        "system:serviceaccount:prod-ns:my-sa"
    );
    assert_eq!(
        normalize_allowed_service_account("system:serviceaccount:local:seed").unwrap(),
        "system:serviceaccount:local:seed"
    );
    assert_eq!(
        normalize_allowed_service_account(" system:serviceaccount:kube-system:default ").unwrap(),
        "system:serviceaccount:kube-system:default"
    );

    for invalid in [
        "",
        "   ",
        "invalid-no-slash",
        "/console",
        "local/",
        "/",
        "local/a/b",
        "local:bad/console",
        "local/con:sole",
        "local/con sole",
        "system:serviceaccount:",
        "system:serviceaccount:local",
        "system:serviceaccount::seed",
        "system:serviceaccount:local:",
        "system:serviceaccount:local:seed:extra",
        "system:serviceaccount:ns:sa/extra",
        "system:serviceaccount:ns/extra:sa",
        "system:serviceaccount:ns/sa",
        "system:serviceaccount:local:my sa",
    ] {
        assert!(
            normalize_allowed_service_account(invalid).is_err(),
            "invalid allowed service account {invalid:?} must be rejected"
        );
    }

    for ctrl in [
        "local/console\n",
        "local/console\r\n",
        "local/console\t",
        "local/console\0",
        "system:serviceaccount:local:seed\u{0085}",
    ] {
        let err = normalize_allowed_service_account(ctrl)
            .expect_err("control characters in allowed service account must be rejected");
        assert!(
            err.contains("control characters"),
            "unexpected error for {ctrl:?}: {err}"
        );
        assert!(
            !err.contains('\r') && !err.contains('\n') && !err.contains('\0'),
            "error must not echo raw control chars for {ctrl:?}: {err:?}"
        );
    }
}

#[tokio::test]
async fn k8s_tokenreview_allowed_service_accounts_enforces_allowlist() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    for bad_entry in ["invalid-no-slash", "system:serviceaccount:local:sa/extra"] {
        let mut bad_cfg = K8sTokenReviewConfig::new("https://kubernetes.default.svc", "jj-server");
        bad_cfg.allowed_service_accounts = vec![bad_entry.to_string()];
        assert!(
            K8sTokenReviewValidator::new(bad_cfg).is_err(),
            "malformed allowlist entry {bad_entry:?} must fail validator construction"
        );
    }

    let console_token = make_test_k8s_sa_jwt("tok-console");
    let seed_token = make_test_k8s_sa_jwt("tok-seed");
    let intruder_token = make_test_k8s_sa_jwt("tok-intruder");

    let console_tok_c = console_token.clone();
    let seed_tok_c = seed_token.clone();
    let intruder_tok_c = intruder_token.clone();
    let review_requests = Arc::new(AtomicUsize::new(0));
    let review_requests_srv = Arc::clone(&review_requests);
    let app = axum::Router::new().route(
        "/apis/authentication.k8s.io/v1/tokenreviews",
        axum::routing::post(move |axum::Json(payload): axum::Json<serde_json::Value>| {
            let console_tok = console_tok_c.clone();
            let seed_tok = seed_tok_c.clone();
            let intruder_tok = intruder_tok_c.clone();
            let requests = Arc::clone(&review_requests_srv);
            async move {
                requests.fetch_add(1, Ordering::SeqCst);
                let token = payload["spec"]["token"].as_str().unwrap_or("");
                let username = if token == console_tok {
                    "system:serviceaccount:local:console"
                } else if token == seed_tok {
                    "system:serviceaccount:local:seed"
                } else if token == intruder_tok {
                    "system:serviceaccount:local:intruder"
                } else {
                    return (
                        axum::http::StatusCode::CREATED,
                        axum::Json(serde_json::json!({
                            "apiVersion": "authentication.k8s.io/v1",
                            "kind": "TokenReview",
                            "status": {
                                "authenticated": false,
                                "error": "unexpected token in test"
                            }
                        })),
                    );
                };
                (
                    axum::http::StatusCode::CREATED,
                    axum::Json(serde_json::json!({
                        "apiVersion": "authentication.k8s.io/v1",
                        "kind": "TokenReview",
                        "status": {
                            "authenticated": true,
                            "audiences": ["jj-server"],
                            "user": { "username": username }
                        }
                    })),
                )
            }
        }),
    );

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let mut cfg = K8sTokenReviewConfig::new(format!("http://{addr}"), "jj-server");
    cfg.allowed_service_accounts = vec![
        "local/console".to_string(),
        "system:serviceaccount:local:seed".to_string(),
    ];
    let validator = K8sTokenReviewValidator::new(cfg).unwrap();

    let console = validator.verify_detailed(&console_token).await.unwrap();
    assert_eq!(
        console.identity.subject,
        "system:serviceaccount:local:console"
    );
    let seed = validator.verify_detailed(&seed_token).await.unwrap();
    assert_eq!(seed.identity.subject, "system:serviceaccount:local:seed");
    let intruder = validator.verify_detailed(&intruder_token).await;
    assert_eq!(
        intruder,
        Err(VerifyError::InvalidCredential(
            "Kubernetes ServiceAccount 'system:serviceaccount:local:intruder' is not in allowed service accounts"
                .to_string()
        ))
    );
    assert_eq!(review_requests.load(Ordering::SeqCst), 3);

    // A repeat request with the same disallowed ServiceAccount token is served from the
    // short-TTL negative cache without sending another outbound TokenReview.
    let intruder_cached = validator.verify_detailed(&intruder_token).await;
    assert_eq!(
        intruder_cached,
        Err(VerifyError::InvalidCredential(
            "Kubernetes ServiceAccount is not in allowed service accounts".to_string()
        ))
    );
    assert_eq!(review_requests.load(Ordering::SeqCst), 3);

    // Default empty allowlist permits any authenticated ServiceAccount.
    let open_validator = K8sTokenReviewValidator::new(K8sTokenReviewConfig::new(
        format!("http://{addr}"),
        "jj-server",
    ))
    .unwrap();
    let intruder_open = open_validator
        .verify_detailed(&intruder_token)
        .await
        .unwrap();
    assert_eq!(
        intruder_open.identity.subject,
        "system:serviceaccount:local:intruder"
    );

    server.abort();
}
