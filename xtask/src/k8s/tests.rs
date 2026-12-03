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

use std::ffi::OsStr;

use super::*;
use crate::state::workspace_root;

#[test]
fn kind_command_sets_podman_experimental_provider_only_for_podman() {
    let podman_cmd = kind_command("podman");
    let podman_env = podman_cmd
        .get_envs()
        .find(|(k, _)| *k == OsStr::new("KIND_EXPERIMENTAL_PROVIDER"))
        .and_then(|(_, v)| v);
    assert_eq!(podman_env, Some(OsStr::new("podman")));

    let docker_cmd = kind_command("docker");
    let docker_env = docker_cmd
        .get_envs()
        .find(|(k, _)| *k == OsStr::new("KIND_EXPERIMENTAL_PROVIDER"));
    assert!(docker_env.is_none());
}

#[test]
fn validate_k8s_options_rejects_invalid_env_names_and_port_combinations() {
    assert!(
        validate_k8s_options(
            K8sProvider::PodmanKube,
            "alice",
            K8sMode::Sqlite,
            8080,
            8082
        )
        .is_err()
    );
    assert_eq!(
        validate_k8s_options(
            K8sProvider::PodmanKube,
            "default",
            K8sMode::Sqlite,
            8080,
            8082
        )
        .unwrap(),
        (8080, None)
    );
    assert_eq!(
        validate_k8s_options(
            K8sProvider::PodmanKube,
            "default",
            K8sMode::Multiregion,
            8080,
            8082
        )
        .unwrap(),
        (8081, Some(8082))
    );
    assert!(
        validate_k8s_options(
            K8sProvider::PodmanKube,
            "default",
            K8sMode::Sqlite,
            9090,
            8082
        )
        .is_err()
    );
    assert_eq!(
        validate_k8s_options(K8sProvider::Kind, "alice", K8sMode::Sqlite, 9090, 8082).unwrap(),
        (9090, None)
    );
    assert!(
        validate_k8s_options(K8sProvider::Kind, "alice", K8sMode::Multiregion, 8080, 8081).is_err()
    );
    assert!(validate_k8s_options(K8sProvider::Kind, "alice", K8sMode::Sqlite, 0, 8082).is_err());
    assert!(
        validate_k8s_options(K8sProvider::Kind, "alice", K8sMode::Multiregion, 0, 8082).is_err()
    );
    assert!(
        validate_k8s_options(K8sProvider::Kind, "alice", K8sMode::Multiregion, 8080, 0).is_err()
    );
    assert!(
        validate_k8s_options(K8sProvider::PodmanKube, "default", K8sMode::Sqlite, 0, 8082).is_err()
    );
    assert!(
        validate_k8s_options(
            K8sProvider::PodmanKube,
            "default",
            K8sMode::Multiregion,
            8080,
            0
        )
        .is_err()
    );

    // `kind` cluster names (`jj-server-<env>`) must be lowercase RFC-1123 labels <= 63 chars.
    assert!(
        validate_k8s_options(K8sProvider::Kind, "My_Env", K8sMode::Sqlite, 8080, 8082).is_err()
    );
    assert!(
        validate_k8s_options(K8sProvider::Kind, "bad_env", K8sMode::Sqlite, 8080, 8082).is_err()
    );
    assert!(
        validate_k8s_options(K8sProvider::Kind, "trailing-", K8sMode::Sqlite, 8080, 8082).is_err()
    );
    assert!(
        validate_k8s_options(K8sProvider::Kind, "-leading", K8sMode::Sqlite, 8080, 8082).is_err()
    );
    let too_long = "a".repeat(54); // "jj-server-" (10) + 54 = 64 > 63
    assert!(
        validate_k8s_options(K8sProvider::Kind, &too_long, K8sMode::Sqlite, 8080, 8082).is_err()
    );
    let exact_limit = "a".repeat(53); // "jj-server-" (10) + 53 = 63
    assert_eq!(
        validate_k8s_options(K8sProvider::Kind, &exact_limit, K8sMode::Sqlite, 8080, 8082).unwrap(),
        (8080, None)
    );
}

#[test]
fn prepare_k8s_up_validates_explicit_provider_clis_and_custom_kubectl() {
    let root = workspace_root();
    let custom_kubectl = PathBuf::from("/opt/custom/kubectl");

    // Explicit `kind` rejects missing `kind`, missing/invalid `kubectl`, or missing container runtime.
    let err = prepare_k8s_up_with(
        &root,
        "alice",
        K8sMode::Sqlite,
        K8sProvider::Kind,
        ContainerRuntimeChoice::Auto,
        8080,
        8082,
        || false,
        || Ok(Some(custom_kubectl.clone())),
        || true,
        |_| Ok("docker".to_string()),
    )
    .unwrap_err();
    assert!(err.to_string().contains("requires `kind`"), "err: {err}");

    let err = prepare_k8s_up_with(
        &root,
        "alice",
        K8sMode::Sqlite,
        K8sProvider::Kind,
        ContainerRuntimeChoice::Auto,
        8080,
        8082,
        || true,
        || Err("KUBECTL_BIN missing".into()),
        || true,
        |_| Ok("docker".to_string()),
    )
    .unwrap_err();
    assert!(
        err.to_string().contains("KUBECTL_BIN missing"),
        "err: {err}"
    );

    let err = prepare_k8s_up_with(
        &root,
        "alice",
        K8sMode::Sqlite,
        K8sProvider::Kind,
        ContainerRuntimeChoice::Auto,
        8080,
        8082,
        || true,
        || Ok(None),
        || true,
        |_| Ok("docker".to_string()),
    )
    .unwrap_err();
    assert!(err.to_string().contains("kubectl"), "err: {err}");

    let err = prepare_k8s_up_with(
        &root,
        "alice",
        K8sMode::Sqlite,
        K8sProvider::Kind,
        ContainerRuntimeChoice::Auto,
        8080,
        8082,
        || true,
        || Ok(Some(custom_kubectl.clone())),
        || true,
        |_| Err("no running docker/podman".into()),
    )
    .unwrap_err();
    assert!(
        err.to_string().contains("no running docker/podman"),
        "err: {err}"
    );

    // Explicit `podman-kube` checks options before CLIs, and rejects missing `podman`.
    let err = prepare_k8s_up_with(
        &root,
        "alice",
        K8sMode::Sqlite,
        K8sProvider::PodmanKube,
        ContainerRuntimeChoice::Auto,
        8080,
        8082,
        || false,
        || Err("unused".into()),
        || false,
        |_| Err("unused".into()),
    )
    .unwrap_err();
    assert!(err.to_string().contains("--env alice"), "err: {err}");

    let err = prepare_k8s_up_with(
        &root,
        "default",
        K8sMode::Sqlite,
        K8sProvider::PodmanKube,
        ContainerRuntimeChoice::Auto,
        8080,
        8082,
        || false,
        || Err("unused".into()),
        || false,
        |_| Err("unused".into()),
    )
    .unwrap_err();
    assert!(err.to_string().contains("requires `podman`"), "err: {err}");

    // `Auto` selects `kind` with custom `KUBECTL_BIN` when both `kind` and `kubectl` resolve.
    let plan = prepare_k8s_up_with(
        &root,
        "dev-1",
        K8sMode::Sqlite,
        K8sProvider::Auto,
        ContainerRuntimeChoice::Auto,
        9090,
        8082,
        || true,
        || Ok(Some(custom_kubectl.clone())),
        || false,
        |_| Ok("podman".to_string()),
    )
    .unwrap();
    assert_eq!(
        plan,
        K8sUpPlan {
            mode: K8sMode::Sqlite,
            primary_port: 9090,
            peer_port: None,
            target: K8sUpTarget::Kind {
                cluster_name: "jj-server-dev-1".to_string(),
                container_runtime: "podman".to_string(),
                kubectl_bin: custom_kubectl,
            },
        }
    );

    // `Auto` propagates an explicit invalid `KUBECTL_BIN` error even when `podman` is available.
    let err = prepare_k8s_up_with(
        &root,
        "default",
        K8sMode::Sqlite,
        K8sProvider::Auto,
        ContainerRuntimeChoice::Auto,
        8080,
        8082,
        || true,
        || Err("KUBECTL_BIN points to non-executable file: /tmp/bad-kubectl".into()),
        || true,
        |_| Ok("docker".to_string()),
    )
    .unwrap_err();
    assert!(
        err.to_string().contains("KUBECTL_BIN"),
        "expected explicit KUBECTL_BIN error to propagate in Auto mode, got: {err}"
    );

    // `Auto` still falls back to `podman-kube` when `kubectl` is simply absent from PATH.
    let fallback_plan = prepare_k8s_up_with(
        &root,
        "default",
        K8sMode::Sqlite,
        K8sProvider::Auto,
        ContainerRuntimeChoice::Auto,
        8080,
        8082,
        || true,
        || Ok(None),
        || true,
        |_| unreachable!("podman-kube fallback should not probe container runtime"),
    )
    .unwrap();
    assert_eq!(
        fallback_plan,
        K8sUpPlan {
            mode: K8sMode::Sqlite,
            primary_port: 8080,
            peer_port: None,
            target: K8sUpTarget::PodmanKube,
        }
    );

    // `--runtime docker` must NOT silently fall back to `podman-kube` in `Auto`, and is rejected
    // for explicit `PodmanKube`.
    let err = prepare_k8s_up_with(
        &root,
        "default",
        K8sMode::Sqlite,
        K8sProvider::Auto,
        ContainerRuntimeChoice::Docker,
        8080,
        8082,
        || false,
        || Ok(None),
        || true,
        |_| unreachable!("Auto with missing kind must fail before detecting runtime"),
    )
    .unwrap_err();
    assert!(
        err.to_string().contains("--runtime docker") && err.to_string().contains("kind"),
        "expected error rejecting podman-kube fallback under --runtime docker, got: {err}"
    );

    let err = prepare_k8s_up_with(
        &root,
        "default",
        K8sMode::Sqlite,
        K8sProvider::Auto,
        ContainerRuntimeChoice::Docker,
        8080,
        8082,
        || true,
        || Ok(None),
        || true,
        |_| unreachable!("Auto with missing kubectl must fail before detecting runtime"),
    )
    .unwrap_err();
    assert!(
        err.to_string().contains("--runtime docker") && err.to_string().contains("kubectl"),
        "expected error rejecting podman-kube fallback when kubectl missing under --runtime docker, got: {err}"
    );

    let err = prepare_k8s_up_with(
        &root,
        "default",
        K8sMode::Sqlite,
        K8sProvider::PodmanKube,
        ContainerRuntimeChoice::Docker,
        8080,
        8082,
        || false,
        || Ok(None),
        || true,
        |_| unreachable!(),
    )
    .unwrap_err();
    assert!(
        err.to_string().contains("--runtime docker") && err.to_string().contains("podman-kube"),
        "expected error rejecting --runtime docker with podman-kube, got: {err}"
    );
}

#[test]
fn k8s_mode_pod_and_service_names_match_clusterip_manifests() {
    let root = workspace_root();
    for mode in [
        K8sMode::Memory,
        K8sMode::Sqlite,
        K8sMode::Postgres,
        K8sMode::Spanner,
        K8sMode::Multiregion,
    ] {
        let body = fs::read_to_string(root.join(mode.manifest_rel_path())).unwrap();
        assert!(
            body.contains(&format!("name: {}", mode.pod_name())),
            "{} missing pod {}",
            mode.manifest_rel_path(),
            mode.pod_name()
        );
        assert!(
            body.contains(&format!("name: {}", mode.service_name())),
            "{} missing service {}",
            mode.manifest_rel_path(),
            mode.service_name()
        );
        for container in mode
            .pod_dependency_containers()
            .iter()
            .chain(mode.pod_server_containers())
        {
            assert!(
                body.contains(&format!("- name: {container}")),
                "{} missing container {container}",
                mode.manifest_rel_path()
            );
        }
        assert!(
            body.contains("type: ClusterIP"),
            "{} must use ClusterIP",
            mode.manifest_rel_path()
        );
        assert!(
            !body.contains("NodePort") && !body.contains("LoadBalancer"),
            "{} must not expose NodePort or LoadBalancer",
            mode.manifest_rel_path()
        );
    }
}

#[cfg(unix)]
fn write_executable(path: &Path, script: &str) {
    use std::os::unix::fs::PermissionsExt;
    fs::write(path, script).unwrap();
    fs::set_permissions(path, fs::Permissions::from_mode(0o755)).unwrap();
}

#[test]
fn filter_non_pvc_manifest_docs_strips_pvcs_and_preserves_workloads() {
    let root = workspace_root();
    let sqlite_yaml = fs::read_to_string(root.join("deploy/k8s/sqlite.yaml")).unwrap();
    let filtered = filter_non_pvc_manifest_docs(&sqlite_yaml);
    assert!(
        !filtered.contains("kind: PersistentVolumeClaim") && !filtered.contains("accessModes:"),
        "PVC document must be stripped when preserving storage:\n{filtered}"
    );
    assert!(
        filtered.contains("kind: Pod")
            && filtered.contains("name: jj-server-sqlite")
            && filtered.contains("claimName: jj-server-sqlite-pvc"),
        "Pod document must be kept intact:\n{filtered}"
    );
    assert!(
        filtered.contains("kind: Service") && filtered.contains("name: jj-server"),
        "Service document must be kept:\n{filtered}"
    );

    let pvc_only = "apiVersion: v1\nkind: PersistentVolumeClaim\nmetadata:\n  name: only-pvc\n";
    assert_eq!(filter_non_pvc_manifest_docs(pvc_only), "");
}

#[test]
fn should_create_kind_cluster_reuses_owned_cluster_and_rejects_unowned() {
    assert!(should_create_kind_cluster("jj-server-dev", false, None).unwrap());
    assert!(should_create_kind_cluster("jj-server-dev", true, None).is_err());

    let mut owned = EnvState::new("dev", "k8s-sqlite", "kind", "stopped", None, AuthMode::None);
    owned.compute_stopped = true;
    owned.resources.kind_cluster = Some("jj-server-dev".to_string());
    owned.resources.kind_cluster_created = true;

    // Owned cluster exists -> reuse without calling `kind create cluster`.
    assert!(!should_create_kind_cluster("jj-server-dev", true, Some(&owned)).unwrap());
    // Owned cluster deleted out-of-band -> recreate.
    assert!(should_create_kind_cluster("jj-server-dev", false, Some(&owned)).unwrap());

    // Pre-existing unowned state or mismatched cluster name must still fail closed.
    let mut unowned = owned.clone();
    unowned.resources.kind_cluster_created = false;
    assert!(should_create_kind_cluster("jj-server-dev", true, Some(&unowned)).is_err());

    let mut other = owned;
    other.resources.kind_cluster = Some("jj-server-other".to_string());
    assert!(should_create_kind_cluster("jj-server-dev", true, Some(&other)).is_err());
}

#[cfg(unix)]
#[test]
fn down_k8s_preserves_pvcs_and_cluster_without_purge_and_deletes_owned_cluster_on_purge() {
    use crate::state::load_state;

    let _proc_guard = crate::lock_test_proc();
    let tmp = tempfile::tempdir().unwrap();
    let manifest_dir = tmp.path().join("deploy/k8s");
    fs::create_dir_all(&manifest_dir).unwrap();
    let sqlite_manifest =
        fs::read_to_string(workspace_root().join("deploy/k8s/sqlite.yaml")).unwrap();
    fs::write(manifest_dir.join("sqlite.yaml"), &sqlite_manifest).unwrap();

    let calls_log = tmp.path().join("calls.log");
    let stdin_capture = tmp.path().join("kubectl-stdin.yaml");
    let fake_kubectl_ok = tmp.path().join("kubectl-ok.sh");
    let fake_kubectl_fail = tmp.path().join("kubectl-fail.sh");
    let fake_kind = tmp.path().join("kind-ok.sh");
    write_executable(
        &fake_kubectl_ok,
        &format!(
            "#!/bin/sh\necho \"kubectl $*\" >> \"{}\"\ncat > \"{}\"\nexit 0\n",
            calls_log.display(),
            stdin_capture.display()
        ),
    );
    write_executable(
        &fake_kubectl_fail,
        &format!(
            "#!/bin/sh\necho \"kubectl $*\" >> \"{}\"\ncat > /dev/null\necho \"connection refused\" >&2\nexit 1\n",
            calls_log.display()
        ),
    );
    write_executable(
        &fake_kind,
        &format!(
            "#!/bin/sh\necho \"kind $*\" >> \"{}\"\nif [ \"$1\" = \"get\" ] && [ \"$2\" = \"clusters\" ]; then echo \"jj-server-dev\"; fi\nexit 0\n",
            calls_log.display()
        ),
    );

    let mut created_state = EnvState::new(
        "dev",
        "k8s-sqlite",
        "kind",
        "http://127.0.0.1:8080",
        None,
        AuthMode::None,
    );
    created_state.resources.container_runtime = Some("docker".to_string());
    created_state.resources.kind_cluster = Some("jj-server-dev".to_string());
    created_state.resources.kind_cluster_created = true;
    created_state.resources.kube_context = Some("kind-jj-server-dev".to_string());
    created_state.resources.kube_manifest = Some("deploy/k8s/sqlite.yaml".to_string());

    // Non-purge `down` on a created kind cluster deletes only non-PVC resources, keeps the
    // cluster intact, and retains storage-only state (`compute_stopped = true`).
    down_k8s_with(
        tmp.path(),
        &mut created_state,
        false,
        || Ok(fake_kubectl_ok.clone()),
        &fake_kind,
    )
    .unwrap();
    let calls = fs::read_to_string(&calls_log).unwrap();
    assert!(
        !calls.contains("kind delete cluster"),
        "non-purge down must keep kind cluster intact, got:\n{calls}"
    );
    assert!(
        calls.contains("kubectl --context kind-jj-server-dev delete --ignore-not-found -f -"),
        "non-purge down must pipe filtered non-PVC manifest to kubectl, got:\n{calls}"
    );
    let piped = fs::read_to_string(&stdin_capture).unwrap();
    assert!(
        !piped.contains("PersistentVolumeClaim")
            && piped.contains("kind: Pod")
            && piped.contains("kind: Service"),
        "filtered kubectl stdin must omit PVC and keep Pod + Service:\n{piped}"
    );
    assert!(created_state.compute_stopped);
    assert_eq!(created_state.endpoints.primary, "stopped");
    assert!(created_state.resources.kind_cluster_created);
    let persisted = load_state(tmp.path(), "dev")
        .unwrap()
        .expect("storage-only state must be persisted for non-purge kind down");
    assert!(persisted.compute_stopped);
    assert!(persisted.resources.kind_cluster_created);

    // Subsequent `down --purge` on that retained state skips kubectl and deletes the kind cluster.
    fs::write(&calls_log, "").unwrap();
    down_k8s_with(
        tmp.path(),
        &mut created_state,
        true,
        || Err("kubectl must not be resolved when purging a created kind cluster".into()),
        &fake_kind,
    )
    .unwrap();
    let calls = fs::read_to_string(&calls_log).unwrap();
    assert!(
        !calls.contains("kubectl "),
        "kubectl delete should be skipped when purging a created kind cluster, got:\n{calls}"
    );
    assert!(
        calls.contains("kind delete cluster --name jj-server-dev"),
        "expected kind cluster deletion on purge, got:\n{calls}"
    );
    assert!(!created_state.compute_stopped);
    assert!(!created_state.resources.kind_cluster_created);
    assert!(created_state.resources.kind_cluster.is_none());

    // Pre-existing unowned kind cluster (`kind_cluster_created = false`):
    // - without `--purge`: strips PVCs, does NOT write a retained state file, propagates errors;
    // - with `--purge`: deletes full manifest (including PVCs), STILL never deletes the cluster.
    fs::write(&calls_log, "").unwrap();
    let mut preexisting_state = EnvState::new(
        "unowned",
        "k8s-sqlite",
        "kind",
        "http://127.0.0.1:8080",
        None,
        AuthMode::None,
    );
    preexisting_state.resources.container_runtime = Some("docker".to_string());
    preexisting_state.resources.kind_cluster = Some("jj-server-unowned".to_string());
    preexisting_state.resources.kind_cluster_created = false;
    preexisting_state.resources.kube_context = Some("kind-jj-server-unowned".to_string());
    preexisting_state.resources.kube_manifest = Some("deploy/k8s/sqlite.yaml".to_string());

    let err = down_k8s_with(
        tmp.path(),
        &mut preexisting_state,
        false,
        || Ok(fake_kubectl_fail.clone()),
        &fake_kind,
    )
    .unwrap_err();
    assert!(
        err.to_string().contains("connection refused"),
        "expected kubectl delete failure in error, got: {err}"
    );
    let calls = fs::read_to_string(&calls_log).unwrap();
    assert!(
        calls.contains("kubectl --context kind-jj-server-unowned delete --ignore-not-found -f -"),
        "expected filtered kubectl delete for preexisting cluster without purge, got:\n{calls}"
    );
    assert!(
        !calls.contains("kind delete cluster"),
        "must never delete preexisting kind cluster, got:\n{calls}"
    );

    fs::write(&calls_log, "").unwrap();
    down_k8s_with(
        tmp.path(),
        &mut preexisting_state,
        false,
        || Ok(fake_kubectl_ok.clone()),
        &fake_kind,
    )
    .unwrap();
    assert!(!preexisting_state.compute_stopped);
    assert!(
        load_state(tmp.path(), "unowned").unwrap().is_none(),
        "unowned kind cluster teardown must not persist a retained state file"
    );

    fs::write(&calls_log, "").unwrap();
    down_k8s_with(
        tmp.path(),
        &mut preexisting_state,
        true,
        || Ok(fake_kubectl_ok.clone()),
        &fake_kind,
    )
    .unwrap();
    let calls = fs::read_to_string(&calls_log).unwrap();
    assert!(
        calls.contains(
            "kubectl --context kind-jj-server-unowned delete --ignore-not-found -f deploy/k8s/sqlite.yaml"
        ),
        "purge on preexisting cluster should delete full manifest including PVCs, got:\n{calls}"
    );
    assert!(
        !calls.contains("kind delete cluster"),
        "purge must still never delete an unowned kind cluster, got:\n{calls}"
    );

    let err = down_k8s_with(
        tmp.path(),
        &mut preexisting_state,
        false,
        || Err("KUBECTL_BIN points to missing executable".into()),
        &fake_kind,
    )
    .unwrap_err();
    assert!(
        err.to_string().contains("KUBECTL_BIN"),
        "expected KUBECTL_BIN failure in error, got: {err}"
    );

    // Non-purge `down` on an owned `kind` cluster that is already absent (e.g. failed partial
    // `up` or out-of-band deletion) clears tracked state and `compute_stopped = false` without
    // calling `kubectl` so neither `down` nor `up --replace` wedges on a missing context.
    let fake_kind_absent = tmp.path().join("kind-absent.sh");
    write_executable(
        &fake_kind_absent,
        &format!(
            "#!/bin/sh\necho \"kind $*\" >> \"{}\"\nexit 0\n",
            calls_log.display()
        ),
    );
    fs::write(&calls_log, "").unwrap();
    let mut absent_state = EnvState::new(
        "gone",
        "k8s-sqlite",
        "kind",
        "http://127.0.0.1:8080",
        None,
        AuthMode::None,
    );
    absent_state.compute_stopped = true;
    absent_state.resources.container_runtime = Some("docker".to_string());
    absent_state.resources.kind_cluster = Some("jj-server-gone".to_string());
    absent_state.resources.kind_cluster_created = true;
    absent_state.resources.kube_context = Some("kind-jj-server-gone".to_string());
    absent_state.resources.kube_manifest = Some("deploy/k8s/sqlite.yaml".to_string());

    down_k8s_with(
        tmp.path(),
        &mut absent_state,
        false,
        || Err("kubectl must not be resolved when owned kind cluster is already absent".into()),
        &fake_kind_absent,
    )
    .unwrap();
    let calls = fs::read_to_string(&calls_log).unwrap();
    assert!(
        calls.contains("kind get clusters") && !calls.contains("kind delete cluster"),
        "expected cluster existence probe without delete, got:\n{calls}"
    );
    assert!(!absent_state.compute_stopped);
    assert!(!absent_state.resources.kind_cluster_created);
    assert!(absent_state.resources.kind_cluster.is_none());
    assert!(absent_state.resources.kube_context.is_none());
    assert!(absent_state.resources.kube_manifest.is_none());

    // Failing `kind get clusters` fails closed rather than dropping tracked ownership.
    let fake_kind_err = tmp.path().join("kind-err.sh");
    write_executable(
        &fake_kind_err,
        "#!/bin/sh\necho \"docker daemon unavailable\" >&2\nexit 1\n",
    );
    let mut err_state = EnvState::new(
        "probe-err",
        "k8s-sqlite",
        "kind",
        "http://127.0.0.1:8080",
        None,
        AuthMode::None,
    );
    err_state.resources.container_runtime = Some("docker".to_string());
    err_state.resources.kind_cluster = Some("jj-server-probe-err".to_string());
    err_state.resources.kind_cluster_created = true;
    err_state.resources.kube_context = Some("kind-jj-server-probe-err".to_string());
    err_state.resources.kube_manifest = Some("deploy/k8s/sqlite.yaml".to_string());

    let probe_err = down_k8s_with(
        tmp.path(),
        &mut err_state,
        false,
        || Err("kubectl must not run when kind probe failed".into()),
        &fake_kind_err,
    )
    .unwrap_err();
    assert!(
        probe_err.to_string().contains("docker daemon unavailable"),
        "unexpected probe error: {probe_err}"
    );
    assert!(err_state.resources.kind_cluster_created);
    assert_eq!(
        err_state.resources.kind_cluster.as_deref(),
        Some("jj-server-probe-err")
    );
}

#[test]
fn build_kind_port_forward_args_includes_metrics_for_postgres_only_when_requested() {
    let with_metrics =
        build_kind_port_forward_args("kind-jj-server-dev", "service/jj-server", 8080, None, true);
    assert_eq!(
        with_metrics,
        vec![
            "--context",
            "kind-jj-server-dev",
            "port-forward",
            "service/jj-server",
            "8080:8080",
            "50052:50052",
            "--address=127.0.0.1",
        ]
    );

    let without_metrics =
        build_kind_port_forward_args("kind-jj-server-dev", "service/jj-server", 9090, None, false);
    assert_eq!(
        without_metrics,
        vec![
            "--context",
            "kind-jj-server-dev",
            "port-forward",
            "service/jj-server",
            "9090:8080",
            "--address=127.0.0.1",
        ]
    );

    let multi = build_kind_port_forward_args(
        "kind-jj-server-dev",
        "service/jj-server-multiregion",
        8081,
        Some(8082),
        false,
    );
    assert_eq!(
        multi,
        vec![
            "--context",
            "kind-jj-server-dev",
            "port-forward",
            "service/jj-server-multiregion",
            "8081:8081",
            "8082:8082",
            "--address=127.0.0.1",
        ]
    );
}

#[cfg(unix)]
#[test]
fn ensure_podman_postgres_pod_ready_waits_and_restarts_exited_server() {
    let _proc_guard = crate::lock_test_proc();
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap();
    let tmp = tempfile::tempdir().unwrap();
    let calls_log = tmp.path().join("podman.log");
    let pg_attempts = tmp.path().join("pg-attempts");
    let minio_attempts = tmp.path().join("minio-attempts");
    let server_state = tmp.path().join("server-running");
    fs::write(&server_state, "false\n").unwrap();

    let fake_podman = tmp.path().join("fake-podman.sh");
    write_executable(
        &fake_podman,
        &format!(
            r#"#!/bin/sh
echo "$*" >> "{calls}"
case "$1" in
  inspect)
target="$4"
case "$target" in
  jj-server-postgres-postgres|jj-server-postgres-minio)
    echo "true"
    exit 0
    ;;
  jj-server-postgres-jj-server)
    cat "{srv}"
    exit 0
    ;;
esac
;;
  exec)
if [ "$3" = "pg_isready" ]; then
  n=0
  [ -f "{pg}" ] && n="$(cat "{pg}")"
  n=$((n + 1))
  echo "$n" > "{pg}"
  [ "$n" -ge 2 ] && exit 0 || exit 1
else
  n=0
  [ -f "{minio}" ] && n="$(cat "{minio}")"
  n=$((n + 1))
  echo "$n" > "{minio}"
  [ "$n" -ge 2 ] && exit 0 || exit 1
fi
;;
  start)
echo "true" > "{srv}"
exit 0
;;
esac
exit 1
"#,
            calls = calls_log.display(),
            srv = server_state.display(),
            pg = pg_attempts.display(),
            minio = minio_attempts.display(),
        ),
    );

    rt.block_on(ensure_podman_postgres_pod_ready_with_bin(
        &fake_podman,
        "jj-server-postgres",
        Duration::from_secs(5),
        Duration::from_millis(10),
    ))
    .unwrap();

    let calls = fs::read_to_string(&calls_log).unwrap();
    assert!(
        calls.contains("exec jj-server-postgres-postgres pg_isready"),
        "expected pg_isready probe, got:\n{calls}"
    );
    assert!(
        calls.contains("start jj-server-postgres-jj-server"),
        "expected exited server container to be restarted, got:\n{calls}"
    );

    // When the server container is already running, `podman start` must not be called.
    fs::write(&calls_log, "").unwrap();
    rt.block_on(ensure_podman_postgres_pod_ready_with_bin(
        &fake_podman,
        "jj-server-postgres",
        Duration::from_secs(5),
        Duration::from_millis(10),
    ))
    .unwrap();
    let second_calls = fs::read_to_string(&calls_log).unwrap();
    assert!(
        !second_calls.contains("start jj-server-postgres-jj-server"),
        "running server should not be restarted, got:\n{second_calls}"
    );
}

#[cfg(unix)]
#[test]
fn ensure_podman_postgres_pod_ready_fails_fast_when_dependency_exits() {
    let _proc_guard = crate::lock_test_proc();
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap();
    let tmp = tempfile::tempdir().unwrap();
    let fake_pg_dead = tmp.path().join("podman-pg-dead.sh");
    write_executable(
        &fake_pg_dead,
        "#!/bin/sh\nif [ \"$1\" = \"inspect\" ] && [ \"$4\" = \"jj-server-postgres-postgres\" ]; then echo \"false\"; exit 0; fi\nexit 1\n",
    );
    let err = rt
        .block_on(ensure_podman_postgres_pod_ready_with_bin(
            &fake_pg_dead,
            "jj-server-postgres",
            Duration::from_secs(5),
            Duration::from_millis(10),
        ))
        .unwrap_err();
    assert!(
        err.to_string()
            .contains("PostgreSQL container 'jj-server-postgres-postgres' exited"),
        "unexpected err: {err}"
    );

    let fake_minio_dead = tmp.path().join("podman-minio-dead.sh");
    write_executable(
        &fake_minio_dead,
        r#"#!/bin/sh
case "$1" in
  inspect)
if [ "$4" = "jj-server-postgres-minio" ]; then echo "false"; else echo "true"; fi
exit 0
;;
  exec)
[ "$3" = "pg_isready" ] && exit 0
exit 1
;;
esac
exit 1
"#,
    );
    let err = rt
        .block_on(ensure_podman_postgres_pod_ready_with_bin(
            &fake_minio_dead,
            "jj-server-postgres",
            Duration::from_secs(5),
            Duration::from_millis(10),
        ))
        .unwrap_err();
    assert!(
        err.to_string()
            .contains("MinIO container 'jj-server-postgres-minio' exited"),
        "unexpected err: {err}"
    );
}

#[cfg(unix)]
#[test]
fn ensure_podman_spanner_pod_ready_restarts_exited_server_and_skips_running_server() {
    let _proc_guard = crate::lock_test_proc();
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap();
    let tmp = tempfile::tempdir().unwrap();
    let calls_log = tmp.path().join("podman.log");
    let server_state = tmp.path().join("server-running");
    fs::write(&server_state, "false\n").unwrap();

    let fake_podman = tmp.path().join("fake-podman-spanner.sh");
    write_executable(
        &fake_podman,
        &format!(
            r#"#!/bin/sh
echo "$*" >> "{calls}"
case "$1" in
  inspect)
    case "$4" in
      jj-server-spanner-spanner-emulator|jj-server-spanner-gcs-emulator)
        echo "true"
        exit 0
        ;;
      jj-server-spanner-jj-server)
        cat "{srv}"
        exit 0
        ;;
    esac
    ;;
  start)
    if [ "$2" = "jj-server-spanner-jj-server" ]; then
      echo "true" > "{srv}"
      exit 0
    fi
    ;;
esac
exit 1
"#,
            calls = calls_log.display(),
            srv = server_state.display(),
        ),
    );

    let mut probes = 0usize;
    rt.block_on(ensure_podman_spanner_pod_ready_with(
        &fake_podman,
        K8sMode::Spanner,
        "http://127.0.0.1:8080",
        None,
        Duration::from_secs(5),
        Duration::from_millis(10),
        |url| {
            assert_eq!(url, "http://127.0.0.1:8080");
            probes += 1;
            let running = fs::read_to_string(&server_state).unwrap().trim().eq("true");
            let ready = running && probes >= 2;
            async move {
                if ready {
                    Ok(true)
                } else {
                    Err("connection refused".into())
                }
            }
        },
    ))
    .unwrap();

    let calls = fs::read_to_string(&calls_log).unwrap();
    assert!(
        calls.contains("start jj-server-spanner-jj-server"),
        "expected exited server container to be restarted, got:\n{calls}"
    );

    // Already-running server must NOT be restarted.
    fs::write(&calls_log, "").unwrap();
    rt.block_on(ensure_podman_spanner_pod_ready_with(
        &fake_podman,
        K8sMode::Spanner,
        "http://127.0.0.1:8080",
        None,
        Duration::from_secs(5),
        Duration::from_millis(10),
        |_| async { Ok(true) },
    ))
    .unwrap();
    let second_calls = fs::read_to_string(&calls_log).unwrap();
    assert!(
        !second_calls.contains("start jj-server-spanner-jj-server"),
        "already-running server must not be restarted, got:\n{second_calls}"
    );
}

#[cfg(unix)]
#[test]
fn ensure_podman_spanner_pod_ready_multiregion_monitors_both_servers_and_endpoints() {
    let _proc_guard = crate::lock_test_proc();
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap();
    let tmp = tempfile::tempdir().unwrap();
    let calls_log = tmp.path().join("podman-multi.log");
    let eu_state = tmp.path().join("eu-running");
    fs::write(&eu_state, "false\n").unwrap();

    let fake_podman = tmp.path().join("fake-podman-multi.sh");
    write_executable(
        &fake_podman,
        &format!(
            r#"#!/bin/sh
echo "$*" >> "{calls}"
case "$1" in
  inspect)
    case "$4" in
      jj-server-multiregion-spanner-emulator|jj-server-multiregion-gcs-emulator|jj-server-multiregion-server-us)
        echo "true"
        exit 0
        ;;
      jj-server-multiregion-server-eu)
        cat "{eu}"
        exit 0
        ;;
    esac
    ;;
  start)
    if [ "$2" = "jj-server-multiregion-server-eu" ]; then
      echo "true" > "{eu}"
      exit 0
    fi
    ;;
esac
exit 1
"#,
            calls = calls_log.display(),
            eu = eu_state.display(),
        ),
    );

    let mut eu_probes = 0usize;
    rt.block_on(ensure_podman_spanner_pod_ready_with(
        &fake_podman,
        K8sMode::Multiregion,
        "http://127.0.0.1:8081",
        Some("http://127.0.0.1:8082"),
        Duration::from_secs(5),
        Duration::from_millis(10),
        |url| {
            let is_eu = url == "http://127.0.0.1:8082";
            if is_eu {
                eu_probes += 1;
            }
            let eu_ready =
                eu_probes >= 2 && fs::read_to_string(&eu_state).unwrap().trim() == "true";
            async move {
                if !is_eu || eu_ready {
                    Ok(true)
                } else {
                    Ok(false)
                }
            }
        },
    ))
    .unwrap();

    assert!(
        eu_probes >= 2,
        "readiness must wait until peer endpoint is also healthy (eu_probes={eu_probes})"
    );
    let calls = fs::read_to_string(&calls_log).unwrap();
    assert!(
        calls.contains("start jj-server-multiregion-server-eu"),
        "expected exited server-eu to be restarted, got:\n{calls}"
    );
    assert!(
        !calls.contains("start jj-server-multiregion-server-us"),
        "running server-us must not be restarted, got:\n{calls}"
    );
}

#[cfg(unix)]
#[test]
fn ensure_podman_spanner_pod_ready_fails_fast_when_dependency_exits() {
    let _proc_guard = crate::lock_test_proc();
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap();
    let tmp = tempfile::tempdir().unwrap();

    let fake_sp_dead = tmp.path().join("podman-sp-dead.sh");
    write_executable(
        &fake_sp_dead,
        "#!/bin/sh\nif [ \"$1\" = \"inspect\" ] && [ \"$4\" = \"jj-server-spanner-spanner-emulator\" ]; then echo \"false\"; exit 0; fi\necho \"true\"\nexit 0\n",
    );
    let started = Instant::now();
    let err = rt
        .block_on(ensure_podman_spanner_pod_ready_with(
            &fake_sp_dead,
            K8sMode::Spanner,
            "http://127.0.0.1:8080",
            None,
            Duration::from_secs(10),
            Duration::from_millis(20),
            |_| async { Err("connection refused".into()) },
        ))
        .unwrap_err();
    assert!(started.elapsed() < Duration::from_secs(3));
    assert!(
        err.to_string()
            .contains("jj-server-spanner-spanner-emulator"),
        "unexpected err: {err}"
    );

    let fake_gcs_dead = tmp.path().join("podman-gcs-dead.sh");
    write_executable(
        &fake_gcs_dead,
        "#!/bin/sh\nif [ \"$1\" = \"inspect\" ] && [ \"$4\" = \"jj-server-multiregion-gcs-emulator\" ]; then echo \"false\"; exit 0; fi\necho \"true\"\nexit 0\n",
    );
    let started = Instant::now();
    let err = rt
        .block_on(ensure_podman_spanner_pod_ready_with(
            &fake_gcs_dead,
            K8sMode::Multiregion,
            "http://127.0.0.1:8081",
            Some("http://127.0.0.1:8082"),
            Duration::from_secs(10),
            Duration::from_millis(20),
            |_| async { Err("connection refused".into()) },
        ))
        .unwrap_err();
    assert!(started.elapsed() < Duration::from_secs(3));
    assert!(
        err.to_string()
            .contains("jj-server-multiregion-gcs-emulator"),
        "unexpected err: {err}"
    );
}

#[cfg(unix)]
#[test]
fn ensure_podman_spanner_pod_ready_times_out_with_diagnostics_and_propagates_start_error() {
    let _proc_guard = crate::lock_test_proc();
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap();
    let tmp = tempfile::tempdir().unwrap();

    // Server repeatedly crashes and health check keeps failing -> timeout includes endpoint,
    // container, restart count, last health error, and `logs` hint.
    let fake_crashloop = tmp.path().join("podman-crashloop.sh");
    write_executable(
        &fake_crashloop,
        r#"#!/bin/sh
case "$1" in
  inspect)
    if [ "$4" = "jj-server-spanner-jj-server" ]; then
      echo "false"
    else
      echo "true"
    fi
    exit 0
    ;;
  start)
    exit 0
    ;;
esac
exit 1
"#,
    );
    let err = rt
        .block_on(ensure_podman_spanner_pod_ready_with(
            &fake_crashloop,
            K8sMode::Spanner,
            "http://127.0.0.1:8080",
            None,
            Duration::from_millis(120),
            Duration::from_millis(25),
            |_| async { Err("dial tcp 127.0.0.1:8080: connection refused".into()) },
        ))
        .unwrap_err();
    let msg = err.to_string();
    assert!(
        msg.contains("jj-server-spanner")
            && msg.contains("http://127.0.0.1:8080")
            && msg.contains("jj-server-spanner-jj-server")
            && msg.contains("restarts: ")
            && !msg.contains("restarts: 0")
            && msg.contains("connection refused")
            && msg.contains("logs jj-server-spanner-jj-server"),
        "unexpected timeout diagnostics: {msg}"
    );

    // Failing `podman start` propagates cleanly.
    let fake_start_fail = tmp.path().join("podman-start-fail.sh");
    write_executable(
        &fake_start_fail,
        r#"#!/bin/sh
case "$1" in
  inspect)
    if [ "$4" = "jj-server-spanner-jj-server" ]; then echo "false"; else echo "true"; fi
    exit 0
    ;;
  start)
    echo "unable to start container" >&2
    exit 1
    ;;
esac
exit 1
"#,
    );
    let err = rt
        .block_on(ensure_podman_spanner_pod_ready_with(
            &fake_start_fail,
            K8sMode::Spanner,
            "http://127.0.0.1:8080",
            None,
            Duration::from_secs(5),
            Duration::from_millis(10),
            |_| async { Ok(false) },
        ))
        .unwrap_err();
    assert!(
        err.to_string()
            .contains("podman start jj-server-spanner-jj-server")
            && err.to_string().contains("unable to start container"),
        "unexpected start error: {err}"
    );
}

#[cfg(unix)]
#[test]
fn ensure_podman_spanner_pod_ready_handles_restart_policy_race_backoff_and_probe_timeout() {
    let _proc_guard = crate::lock_test_proc();
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap();
    let tmp = tempfile::tempdir().unwrap();

    // (a) `restartPolicy: Always` race: `inspect` sees `false`, Podman/conmon restarts the
    // container before `podman start` runs so `podman start` exits non-zero, and the follow-up
    // `inspect` sees `true` -> polling continues and succeeds once healthy.
    let race_state = tmp.path().join("race-state");
    fs::write(&race_state, "false\n").unwrap();
    let fake_race = tmp.path().join("podman-restart-race.sh");
    write_executable(
        &fake_race,
        &format!(
            r#"#!/bin/sh
case "$1" in
  inspect)
    if [ "$4" = "jj-server-spanner-jj-server" ]; then
      cat "{st}"
    else
      echo "true"
    fi
    exit 0
    ;;
  start)
    echo "true" > "{st}"
    echo "Error: container is already running" >&2
    exit 125
    ;;
esac
exit 1
"#,
            st = race_state.display(),
        ),
    );
    rt.block_on(ensure_podman_spanner_pod_ready_with(
        &fake_race,
        K8sMode::Spanner,
        "http://127.0.0.1:8080",
        None,
        Duration::from_secs(5),
        Duration::from_millis(10),
        |_| {
            let running = fs::read_to_string(&race_state).unwrap().trim() == "true";
            async move { Ok(running) }
        },
    ))
    .unwrap();

    // (b) Exponential restart pacing bounds restarts on a repeatedly exiting container instead
    // of calling `podman start` on every poll tick.
    let start_log = tmp.path().join("backoff-starts.log");
    let fake_backoff = tmp.path().join("podman-backoff.sh");
    write_executable(
        &fake_backoff,
        &format!(
            r#"#!/bin/sh
case "$1" in
  inspect)
    if [ "$4" = "jj-server-spanner-jj-server" ]; then echo "false"; else echo "true"; fi
    exit 0
    ;;
  start)
    echo "start $2" >> "{log}"
    exit 0
    ;;
esac
exit 1
"#,
            log = start_log.display(),
        ),
    );
    // With poll_interval=20ms over 240ms: ~12 ticks, but exponential backoff (40ms, 80ms, 160ms)
    // limits restarts to at most 4.
    let err = rt
        .block_on(ensure_podman_spanner_pod_ready_with(
            &fake_backoff,
            K8sMode::Spanner,
            "http://127.0.0.1:8080",
            None,
            Duration::from_millis(240),
            Duration::from_millis(20),
            |_| async { Err("connection refused".into()) },
        ))
        .unwrap_err();
    assert!(err.to_string().contains("restarts: "));
    let starts = fs::read_to_string(&start_log).unwrap().lines().count();
    assert!(
        (2..=4).contains(&starts),
        "expected exponential backoff to cap restarts to 2..=4 over 240ms, got {starts}"
    );

    // (c) Slow/hanging health probe is cut off by the overall readiness deadline.
    let fake_running = tmp.path().join("podman-all-running.sh");
    write_executable(&fake_running, "#!/bin/sh\necho \"true\"\nexit 0\n");
    let started = Instant::now();
    let err = rt
        .block_on(ensure_podman_spanner_pod_ready_with(
            &fake_running,
            K8sMode::Spanner,
            "http://127.0.0.1:8080",
            None,
            Duration::from_millis(120),
            Duration::from_millis(20),
            |_| async {
                tokio::time::sleep(Duration::from_secs(10)).await;
                Ok(true)
            },
        ))
        .unwrap_err();
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "hanging health probe should be bounded by timeout, took {:?}",
        started.elapsed()
    );
    assert!(
        err.to_string().contains("health probe timed out"),
        "unexpected hanging-probe timeout error: {err}"
    );
}
