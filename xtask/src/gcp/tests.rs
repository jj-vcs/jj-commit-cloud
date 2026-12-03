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

use std::fs;
use std::path::Path;
use std::process::Command;

use super::deploy::{
    IapTunnelRetry, deploy_gce_vm, render_gce_startup_script, spawn_iap_tunnel_with_retry,
};
use super::infra::{
    CLOUD_BUILD_CONFIG, apply_gke_auth_secret, build_env_image_tag_uri, classify_gcloud_exists,
    ensure_gce_auth_secret, ensure_gke_workload_absent, gce_zone_list_filter,
    generate_image_build_id, locate_gcloud_with, locate_kubectl_with, parse_gce_nat_ip,
    pick_zone_from_list, pin_image_uri_with_digest, required_gcp_apis, resolve_pinned_image_uri,
    submit_cloud_build_image, try_locate_kubectl_with,
};
use super::teardown::{down_gcp_resources, down_gcp_with, teardown_result};
use crate::state::{AuthMode, save_state};

use super::*;
use crate::state::{load_state, workspace_root};

#[test]
fn allow_cidr_rejects_open_world_and_ipv6_and_accepts_explicit_ipv4_ranges() {
    assert!(parse_allow_cidr("0.0.0.0/0").is_err());
    assert!(parse_allow_cidr("::/0").is_err());
    assert!(parse_allow_cidr("203.0.113.5").is_err());
    assert!(parse_allow_cidr("203.0.113.0/33").is_err());
    assert!(parse_allow_cidr("2001:db8::/129").is_err());
    assert!(parse_allow_cidr("not-an-ip/24").is_err());

    let v6_err = parse_allow_cidr("2001:db8::/32").unwrap_err();
    assert!(
        v6_err.contains("IPv4-only") && v6_err.contains("xtask up gce"),
        "expected IPv4-only GCE error, got: {v6_err}"
    );

    assert_eq!(
        parse_allow_cidr("203.0.113.0/24").unwrap(),
        "203.0.113.0/24"
    );
    assert_eq!(
        parse_allow_cidr("198.51.100.7/32").unwrap(),
        "198.51.100.7/32"
    );
}

#[test]
fn default_bucket_and_resource_names_include_env_name() {
    assert_eq!(
        blob_bucket_name("example-proj", "default", "us-central1").unwrap(),
        "example-proj-jj-blobs-default-us-central1"
    );
    assert_eq!(
        blob_bucket_name("example-proj", "alice", "europe-west1").unwrap(),
        "example-proj-jj-blobs-alice-europe-west1"
    );
    assert_eq!(env_resource_name("jj-server", "default"), "jj-server");
    assert_eq!(env_resource_name("jj-server", "alice"), "jj-server-alice");

    assert!(validate_gcp_env_name("default").is_ok());
    assert!(validate_gcp_env_name("alice-1").is_ok());
    assert!(validate_gcp_env_name("").is_err());
    assert!(validate_gcp_env_name("Upper").is_err());
    assert!(validate_gcp_env_name("trailing-").is_err());
    assert!(validate_gcp_env_name("way-too-long-environment-name").is_err());

    let t1 = generate_auth_token();
    let t2 = generate_auth_token();
    assert_eq!(t1.len(), 64);
    assert_ne!(t1, t2);
}

#[test]
fn classify_gcloud_exists_propagates_non_not_found_errors() {
    assert!(classify_gcloud_exists(true, "", "spanner instances describe").unwrap());
    assert!(
        !classify_gcloud_exists(
            false,
            "ERROR: (gcloud.spanner.instances.describe) NOT_FOUND: Instance not found",
            "spanner instances describe",
        )
        .unwrap()
    );
    assert!(
        !classify_gcloud_exists(
            false,
            "ERROR: (gcloud.iam.service-accounts.describe) NOT_FOUND: Unknown service account",
            "iam service-accounts describe",
        )
        .unwrap()
    );
    assert!(
        !classify_gcloud_exists(
            false,
            "ERROR: HTTPError 404: The specified bucket does not exist.",
            "storage buckets describe",
        )
        .unwrap()
    );
    let perm_err = classify_gcloud_exists(
        false,
        "ERROR: (gcloud.spanner.instances.describe) PERMISSION_DENIED: caller lacks permission",
        "spanner instances describe",
    )
    .unwrap_err();
    assert!(
        perm_err.to_string().contains("PERMISSION_DENIED"),
        "unexpected err: {perm_err}"
    );
    assert!(
        classify_gcloud_exists(false, "ERROR: network timeout", "storage buckets describe")
            .is_err()
    );
    assert!(classify_gcloud_exists(false, "", "compute instances describe").is_err());
}

#[test]
fn pick_zone_from_list_prefers_zone_a_and_falls_back_cleanly() {
    assert_eq!(
        pick_zone_from_list(
            "us-central1",
            "us-central1-c\nus-central1-a\nus-central1-b\n"
        )
        .unwrap(),
        "us-central1-a"
    );
    assert_eq!(
        pick_zone_from_list(
            "europe-west1",
            "europe-west1-d\neurope-west1-b\neurope-west1-c\n"
        )
        .unwrap(),
        "europe-west1-b"
    );
    assert_eq!(
        pick_zone_from_list(
            "europe-west1",
            "europe-west10-a\neurope-west1-d\neurope-west1-b\n"
        )
        .unwrap(),
        "europe-west1-b"
    );
    assert!(pick_zone_from_list("europe-west1", "europe-west10-a\n").is_err());
    assert!(pick_zone_from_list("europe-west1", "  \n ").is_err());
    assert_eq!(
        gce_zone_list_filter("europe-west1"),
        "name~^europe-west1-[a-z]+$ AND status=UP"
    );
}

fn sample_gcp_opts() -> GcpDeployOptions {
    GcpDeployOptions {
        project_id: "proj-a".to_string(),
        region: "us-central1".to_string(),
        peer_region: None,
        spanner_instance: "jj-server-dev".to_string(),
        spanner_database: "jj-server-alice".to_string(),
        gke_cluster: "jj-server-cluster-alice".to_string(),
        image_override: None,
        local_port: 8080,
        local_peer_port: 8082,
        gce_public_ip: false,
        allow_cidrs: Vec::new(),
    }
}

#[test]
fn validate_gcp_options_rejects_same_peer_region_and_misplaced_gce_public_ip() {
    let mut same_peer = sample_gcp_opts();
    same_peer.peer_region = Some("us-central1".to_string());
    let err = validate_gcp_options("alice", GcpMode::CloudRun, &same_peer).unwrap_err();
    assert!(err.to_string().contains("--peer-region"));
    assert!(validate_gcp_options("alice", GcpMode::Gce, &same_peer).is_err());

    let mut gke_peer = sample_gcp_opts();
    gke_peer.peer_region = Some("europe-west1".to_string());
    assert!(validate_gcp_options("alice", GcpMode::Gke, &gke_peer).is_err());
    assert!(validate_gcp_options("alice", GcpMode::CloudRun, &gke_peer).is_ok());

    let mut pub_ip = sample_gcp_opts();
    pub_ip.gce_public_ip = true;
    pub_ip.allow_cidrs = vec!["203.0.113.0/24".to_string()];
    assert!(validate_gcp_options("alice", GcpMode::CloudRun, &pub_ip).is_err());
    assert!(validate_gcp_options("alice", GcpMode::Gke, &pub_ip).is_err());
    assert!(validate_gcp_options("alice", GcpMode::Gce, &pub_ip).is_ok());

    let mut pub_ip_no_cidr = sample_gcp_opts();
    pub_ip_no_cidr.gce_public_ip = true;
    assert!(validate_gcp_options("alice", GcpMode::Gce, &pub_ip_no_cidr).is_err());

    let mut iap_port_clash = sample_gcp_opts();
    iap_port_clash.peer_region = Some("europe-west1".to_string());
    iap_port_clash.local_peer_port = 8081;
    assert!(validate_gcp_options("alice", GcpMode::Gce, &iap_port_clash).is_err());

    let mut zero_primary = sample_gcp_opts();
    zero_primary.local_port = 0;
    assert!(validate_gcp_options("alice", GcpMode::Gke, &zero_primary).is_err());
    assert!(validate_gcp_options("alice", GcpMode::Gce, &zero_primary).is_err());

    let mut zero_peer = sample_gcp_opts();
    zero_peer.peer_region = Some("europe-west1".to_string());
    zero_peer.local_peer_port = 0;
    assert!(validate_gcp_options("alice", GcpMode::Gce, &zero_peer).is_err());
}

#[test]
fn validate_gcp_options_rejects_blank_and_malformed_identifiers() {
    for bad_project in [
        "", "   ", "Proj-A", "bad_proj", "-proj", "proj-", "p@bad", "p,bad",
    ] {
        let mut opts = sample_gcp_opts();
        opts.project_id = bad_project.to_string();
        assert!(
            validate_gcp_options("alice", GcpMode::CloudRun, &opts).is_err(),
            "expected project `{bad_project}` to fail"
        );
    }

    for bad_region in [
        "",
        "  ",
        "US-Central1",
        "us_central1",
        "us-central1/",
        "us@1",
    ] {
        let mut opts = sample_gcp_opts();
        opts.region = bad_region.to_string();
        assert!(
            validate_gcp_options("alice", GcpMode::CloudRun, &opts).is_err(),
            "expected region `{bad_region}` to fail"
        );

        let mut peer_opts = sample_gcp_opts();
        peer_opts.peer_region = Some(bad_region.to_string());
        assert!(
            validate_gcp_options("alice", GcpMode::CloudRun, &peer_opts).is_err(),
            "expected peer_region `{bad_region}` to fail"
        );
    }

    for bad_inst in ["", "  ", "Bad_Inst", "inst-", "inst/bad"] {
        let mut opts = sample_gcp_opts();
        opts.spanner_instance = bad_inst.to_string();
        assert!(
            validate_gcp_options("alice", GcpMode::CloudRun, &opts).is_err(),
            "expected spanner_instance `{bad_inst}` to fail"
        );
    }

    for bad_db in ["", "  ", "BadDb", "db-", "db_", "db/bad", &"a".repeat(31)] {
        let mut opts = sample_gcp_opts();
        opts.spanner_database = bad_db.to_string();
        assert!(
            validate_gcp_options("alice", GcpMode::CloudRun, &opts).is_err(),
            "expected spanner_database `{bad_db}` to fail"
        );
    }
    let mut underscore_db = sample_gcp_opts();
    underscore_db.spanner_database = "jj_server_1".to_string();
    assert!(validate_gcp_options("alice", GcpMode::CloudRun, &underscore_db).is_ok());

    for bad_cluster in ["", "  ", "Bad_Cluster", "cluster-", &"a".repeat(41)] {
        let mut opts = sample_gcp_opts();
        opts.gke_cluster = bad_cluster.to_string();
        assert!(
            validate_gcp_options("alice", GcpMode::Gke, &opts).is_err(),
            "expected gke_cluster `{bad_cluster}` to fail"
        );
    }

    for bad_image in [
        "",
        "   ",
        "gcr.io/p/img with space",
        "gcr.io/p/\"img\"",
        "-bad",
    ] {
        let mut opts = sample_gcp_opts();
        opts.image_override = Some(bad_image.to_string());
        assert!(
            validate_gcp_options("alice", GcpMode::Gke, &opts).is_err(),
            "expected image `{bad_image}` to fail"
        );
    }
    let mut digest_image = sample_gcp_opts();
    digest_image.image_override = Some(
        "us-central1-docker.pkg.dev/proj-a/jj-server/jj-server@sha256:abcdef012345".to_string(),
    );
    assert!(validate_gcp_options("alice", GcpMode::Gke, &digest_image).is_ok());
}

#[test]
fn ensure_gcp_ownership_preserved_refuses_dropping_any_created_cloud_resource() {
    let mut prev_gke = EnvState::new("alice", "gke", "gcloud", "stopped", None, AuthMode::None);
    prev_gke.project_id = Some("proj-a".to_string());
    prev_gke.compute_stopped = true;
    prev_gke.resources.spanner_instance = Some("jj-server-dev".to_string());
    prev_gke.resources.spanner_instance_created = true;
    prev_gke.resources.spanner_database = Some("jj-server-alice".to_string());
    prev_gke.resources.spanner_database_created = true;
    prev_gke.resources.gke_cluster = Some("jj-server-cluster-alice".to_string());
    prev_gke.resources.gke_region = Some("us-central1".to_string());
    prev_gke.resources.gke_cluster_created = true;
    prev_gke.resources.gcs_buckets_created = vec!["proj-a-jj-blobs-alice-us-central1".to_string()];

    // Matching GKE redeploy keeps all created resources.
    let opts = sample_gcp_opts();
    assert!(ensure_gcp_ownership_preserved(&prev_gke, "alice", GcpMode::Gke, &opts).is_ok());

    // Switching GKE -> Cloud Run would drop tracked created GKE cluster.
    let err =
        ensure_gcp_ownership_preserved(&prev_gke, "alice", GcpMode::CloudRun, &opts).unwrap_err();
    assert!(
        err.to_string()
            .contains("GKE cluster jj-server-cluster-alice")
            && err.to_string().contains("down --env alice --purge"),
        "unexpected err: {err}"
    );

    // Changing project drops all created storage.
    let mut other_proj = sample_gcp_opts();
    other_proj.project_id = "proj-b".to_string();
    assert!(ensure_gcp_ownership_preserved(&prev_gke, "alice", GcpMode::Gke, &other_proj).is_err());

    // Changing Spanner database or instance drops created Spanner storage.
    let mut other_db = sample_gcp_opts();
    other_db.spanner_database = "jj-server-other".to_string();
    let err =
        ensure_gcp_ownership_preserved(&prev_gke, "alice", GcpMode::Gke, &other_db).unwrap_err();
    assert!(err.to_string().contains("Spanner database"));

    let mut other_inst = sample_gcp_opts();
    other_inst.spanner_instance = "other-inst".to_string();
    let err =
        ensure_gcp_ownership_preserved(&prev_gke, "alice", GcpMode::Gke, &other_inst).unwrap_err();
    assert!(err.to_string().contains("Spanner instance"));

    // Dropping --peer-region drops a created peer Cloud Storage bucket.
    let mut prev_multi = EnvState::new(
        "alice",
        "cloud-run",
        "gcloud",
        "stopped",
        None,
        AuthMode::GcloudIdentityToken,
    );
    prev_multi.project_id = Some("proj-a".to_string());
    prev_multi.compute_stopped = true;
    prev_multi.resources.gcs_buckets_created = vec![
        "proj-a-jj-blobs-alice-us-central1".to_string(),
        "proj-a-jj-blobs-alice-europe-west1".to_string(),
    ];
    let err =
        ensure_gcp_ownership_preserved(&prev_multi, "alice", GcpMode::CloudRun, &opts).unwrap_err();
    assert!(
        err.to_string()
            .contains("gs://proj-a-jj-blobs-alice-europe-west1"),
        "unexpected err: {err}"
    );

    let mut matching_multi = sample_gcp_opts();
    matching_multi.peer_region = Some("europe-west1".to_string());
    assert!(
        ensure_gcp_ownership_preserved(&prev_multi, "alice", GcpMode::CloudRun, &matching_multi)
            .is_ok()
    );
}

#[test]
fn parse_gce_nat_ip_validates_non_empty_ip() {
    assert_eq!(
        parse_gce_nat_ip("vm1", "203.0.113.42\n").unwrap(),
        "203.0.113.42"
    );
    assert!(parse_gce_nat_ip("vm1", "").is_err());
    assert!(parse_gce_nat_ip("vm1", "   \n").is_err());
    assert!(parse_gce_nat_ip("vm1", "not-an-ip").is_err());
}

#[test]
fn carry_forward_gcp_ownership_preserves_only_matching_created_resources() {
    let mut prev = EnvState::new("alice", "gke", "gcloud", "stopped", None, AuthMode::None);
    prev.project_id = Some("proj-a".to_string());
    prev.resources.spanner_instance = Some("jj-server-dev".to_string());
    prev.resources.spanner_instance_created = true;
    prev.resources.spanner_database = Some("jj-server-alice".to_string());
    prev.resources.spanner_database_created = true;
    prev.resources.gke_cluster = Some("jj-server-cluster-alice".to_string());
    prev.resources.gke_region = Some("us-central1".to_string());
    prev.resources.gke_cluster_created = true;
    prev.resources.gcs_buckets_created = vec![
        "proj-a-jj-blobs-alice-us-central1".to_string(),
        "proj-a-jj-blobs-alice-asia-east1".to_string(),
    ];

    let opts = GcpDeployOptions {
        project_id: "proj-a".to_string(),
        region: "us-central1".to_string(),
        peer_region: None,
        spanner_instance: "jj-server-dev".to_string(),
        spanner_database: "jj-server-alice".to_string(),
        gke_cluster: "jj-server-cluster-alice".to_string(),
        image_override: None,
        local_port: 8080,
        local_peer_port: 8082,
        gce_public_ip: false,
        allow_cidrs: Vec::new(),
    };
    let mut next = EnvState::new("alice", "gke", "gcloud", "pending", None, AuthMode::None);
    next.project_id = Some("proj-a".to_string());
    carry_forward_gcp_ownership(
        Some(&prev),
        &mut next,
        &opts,
        "proj-a-jj-blobs-alice-us-central1",
        None,
        GcpMode::Gke,
    );
    assert!(next.resources.spanner_instance_created);
    assert!(next.resources.spanner_database_created);
    assert!(next.resources.gke_cluster_created);
    assert_eq!(
        next.resources.gcs_buckets_created,
        vec!["proj-a-jj-blobs-alice-us-central1".to_string()]
    );

    // Different project never carries ownership forward.
    let mut other_proj = EnvState::new("alice", "gke", "gcloud", "pending", None, AuthMode::None);
    other_proj.project_id = Some("proj-b".to_string());
    let mut opts_b = opts;
    opts_b.project_id = "proj-b".to_string();
    carry_forward_gcp_ownership(
        Some(&prev),
        &mut other_proj,
        &opts_b,
        "proj-b-jj-blobs-alice-us-central1",
        None,
        GcpMode::Gke,
    );
    assert!(!other_proj.resources.spanner_instance_created);
    assert!(!other_proj.resources.spanner_database_created);
    assert!(!other_proj.resources.gke_cluster_created);
    assert!(other_proj.resources.gcs_buckets_created.is_empty());
}

#[cfg(unix)]
fn write_executable(path: &Path, script: &str) {
    use std::os::unix::fs::PermissionsExt;
    fs::write(path, script).unwrap();
    fs::set_permissions(path, fs::Permissions::from_mode(0o755)).unwrap();
}

#[cfg(unix)]
#[test]
fn apply_gke_auth_secret_pipes_secret_json_without_exposing_token_in_argv() {
    let _proc_guard = crate::lock_test_proc();
    let tmp = tempfile::tempdir().unwrap();
    let argv_log = tmp.path().join("argv.log");
    let stdin_log = tmp.path().join("stdin.json");
    let fake_kubectl = tmp.path().join("fake-kubectl.sh");
    write_executable(
        &fake_kubectl,
        &format!(
            "#!/bin/sh\necho \"$*\" > \"{}\"\ncat > \"{}\"\nexit 0\n",
            argv_log.display(),
            stdin_log.display()
        ),
    );

    apply_gke_auth_secret(&fake_kubectl, "gke_p_r_c", "jj-server-auth", "tok-123").unwrap();

    let argv = fs::read_to_string(&argv_log).unwrap();
    assert!(argv.contains("--context gke_p_r_c --namespace default apply -f -"));
    assert!(!argv.contains("tok-123"), "token must never appear in argv");

    let body: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(&stdin_log).unwrap()).unwrap();
    assert_eq!(body["kind"], "Secret");
    assert_eq!(body["metadata"]["name"], "jj-server-auth");
    assert_eq!(body["stringData"]["tokens"], "tok-123\n");
}

#[cfg(unix)]
#[test]
fn down_purge_only_deletes_created_resources_and_passes_kube_context() {
    let _proc_guard = crate::lock_test_proc();
    let tmp = tempfile::tempdir().unwrap();
    let calls_log = tmp.path().join("calls.log");
    let fake_gcloud = tmp.path().join("fake-gcloud.sh");
    let fake_kubectl = tmp.path().join("fake-kubectl.sh");
    write_executable(
        &fake_gcloud,
        &format!(
            "#!/bin/sh\necho \"gcloud $*\" >> \"{}\"\nexit 0\n",
            calls_log.display()
        ),
    );
    write_executable(
        &fake_kubectl,
        &format!(
            "#!/bin/sh\necho \"kubectl $*\" >> \"{}\"\nexit 0\n",
            calls_log.display()
        ),
    );

    let manifest_path = tmp.path().join("rendered-gke.yaml");
    fs::write(&manifest_path, "kind: Service\n").unwrap();

    let mut st = EnvState::new(
        "alice",
        "gke",
        "gcloud",
        "http://127.0.0.1:8080",
        None,
        AuthMode::None,
    );
    st.project_id = Some("example-proj".to_string());
    st.resources.gke_cluster = Some("preexisting-cluster".to_string());
    st.resources.gke_region = Some("us-central1".to_string());
    st.resources.gke_cluster_created = false;
    st.resources.kube_context =
        Some("gke_example-proj_us-central1_preexisting-cluster".to_string());
    st.resources.kube_manifest = Some(manifest_path.display().to_string());
    st.resources.gke_auth_secret = Some("jj-server-auth".to_string());
    st.resources.spanner_instance = Some("preexisting-inst".to_string());
    st.resources.spanner_instance_created = false;
    st.resources.spanner_database = Some("jj-server-alice".to_string());
    st.resources.spanner_database_created = true;
    st.resources.gcs_buckets = vec![
        "preexisting-bkt".to_string(),
        "example-proj-jj-blobs-alice-us-central1".to_string(),
    ];
    st.resources.gcs_buckets_created = vec!["example-proj-jj-blobs-alice-us-central1".to_string()];
    save_state(tmp.path(), &st).unwrap();

    down_gcp_resources(
        &fake_gcloud,
        || Ok(fake_kubectl.clone()),
        tmp.path(),
        &mut st,
        true,
        Vec::new(),
    )
    .unwrap();

    let calls = fs::read_to_string(&calls_log).unwrap();
    assert!(
        calls.contains(
            "kubectl --context gke_example-proj_us-central1_preexisting-cluster --namespace default delete --ignore-not-found -f"
        ),
        "expected explicit --context and --namespace in kubectl call, got:\n{calls}"
    );
    assert!(
        calls.contains(
            "kubectl --context gke_example-proj_us-central1_preexisting-cluster --namespace default delete --ignore-not-found secret jj-server-auth"
        ),
        "expected GKE auth secret deletion with --namespace default, got:\n{calls}"
    );
    assert!(
        calls.contains(
            "gcloud spanner databases delete jj-server-alice --instance=preexisting-inst"
        ),
        "expected created Spanner database deletion, got:\n{calls}"
    );
    assert!(
        !calls.contains("spanner instances delete"),
        "must never delete pre-existing Spanner instance:\n{calls}"
    );
    assert!(
        !calls.contains("container clusters delete"),
        "must never delete pre-existing GKE cluster:\n{calls}"
    );
    assert!(
        calls.contains("storage rm --recursive gs://example-proj-jj-blobs-alice-us-central1"),
        "expected created bucket deletion, got:\n{calls}"
    );
    assert!(
        !calls.contains("preexisting-bkt"),
        "must never delete pre-existing bucket:\n{calls}"
    );
}

#[cfg(unix)]
#[test]
fn down_without_purge_retains_storage_only_state_when_created_storage_exists() {
    let _proc_guard = crate::lock_test_proc();
    let tmp = tempfile::tempdir().unwrap();
    let fake_gcloud = tmp.path().join("fake-gcloud.sh");
    let fake_kubectl = tmp.path().join("fake-kubectl.sh");
    write_executable(&fake_gcloud, "#!/bin/sh\nexit 0\n");
    write_executable(&fake_kubectl, "#!/bin/sh\nexit 0\n");

    let mut st = EnvState::new(
        "alice",
        "cloud-run",
        "gcloud",
        "https://jj-server.a.run.app",
        None,
        AuthMode::GcloudIdentityToken,
    );
    st.project_id = Some("example-proj".to_string());
    st.resources.cloud_run_services = vec!["us-central1/jj-server-alice".to_string()];
    st.resources.spanner_instance = Some("jj-server-dev".to_string());
    st.resources.spanner_instance_created = true;
    st.resources.gcs_buckets = vec!["example-proj-jj-blobs-alice-us-central1".to_string()];
    st.resources.gcs_buckets_created = vec!["example-proj-jj-blobs-alice-us-central1".to_string()];
    save_state(tmp.path(), &st).unwrap();

    down_gcp_resources(
        &fake_gcloud,
        || Ok(fake_kubectl.clone()),
        tmp.path(),
        &mut st,
        false,
        Vec::new(),
    )
    .unwrap();

    assert!(st.compute_stopped);
    assert!(st.resources.cloud_run_services.is_empty());
    assert!(st.resources.has_created_cloud_storage());
    let persisted = load_state(tmp.path(), "alice").unwrap().unwrap();
    assert!(persisted.compute_stopped);
    assert!(persisted.resources.spanner_instance_created);
}

#[cfg(unix)]
#[test]
fn down_purge_deletes_empty_spanner_instance_when_db_was_preexisting_or_uncreated() {
    let _proc_guard = crate::lock_test_proc();
    let tmp = tempfile::tempdir().unwrap();
    let calls_log = tmp.path().join("calls.log");
    let fake_gcloud = tmp.path().join("fake-gcloud.sh");
    let fake_kubectl = tmp.path().join("fake-kubectl.sh");
    write_executable(
        &fake_gcloud,
        &format!(
            "#!/bin/sh\necho \"gcloud $*\" >> \"{}\"\nexit 0\n",
            calls_log.display()
        ),
    );
    write_executable(&fake_kubectl, "#!/bin/sh\nexit 0\n");

    let mut st = EnvState::new(
        "alice",
        "cloud-run",
        "gcloud",
        "pending",
        None,
        AuthMode::None,
    );
    st.project_id = Some("example-proj".to_string());
    st.resources.spanner_instance = Some("jj-server-dev".to_string());
    st.resources.spanner_instance_created = true;
    st.resources.spanner_database = Some("jj-server-alice".to_string());
    st.resources.spanner_database_created = false;
    save_state(tmp.path(), &st).unwrap();

    down_gcp_resources(
        &fake_gcloud,
        || Ok(fake_kubectl.clone()),
        tmp.path(),
        &mut st,
        true,
        Vec::new(),
    )
    .unwrap();

    let calls = fs::read_to_string(&calls_log).unwrap();
    assert!(
        calls.contains("gcloud spanner instances delete jj-server-dev"),
        "expected empty created instance to be deleted, got:\n{calls}"
    );
}

#[cfg(unix)]
#[test]
fn down_purge_retains_state_when_created_spanner_instance_holds_other_databases() {
    let _proc_guard = crate::lock_test_proc();
    let tmp = tempfile::tempdir().unwrap();
    let calls_log = tmp.path().join("calls.log");
    let fake_gcloud = tmp.path().join("fake-gcloud.sh");
    let fake_kubectl = tmp.path().join("fake-kubectl.sh");
    write_executable(
        &fake_gcloud,
        &format!(
            "#!/bin/sh\necho \"gcloud $*\" >> \"{}\"\ncase \"$*\" in\n  \"spanner databases list \"*)\n    echo \"projects/example-proj/instances/jj-server-dev/databases/jj-server-bob\"\n    exit 0\n    ;;\n  *)\n    exit 0\n    ;;\nesac\n",
            calls_log.display()
        ),
    );
    write_executable(&fake_kubectl, "#!/bin/sh\nexit 0\n");

    let mut st = EnvState::new(
        "alice",
        "cloud-run",
        "gcloud",
        "https://jj-server.a.run.app",
        None,
        AuthMode::GcloudIdentityToken,
    );
    st.project_id = Some("example-proj".to_string());
    st.resources.cloud_run_services = vec!["us-central1/jj-server-alice".to_string()];
    st.resources.spanner_instance = Some("jj-server-dev".to_string());
    st.resources.spanner_instance_created = true;
    st.resources.spanner_database = Some("jj-server-alice".to_string());
    st.resources.spanner_database_created = true;
    st.resources.gcs_buckets = vec!["example-proj-jj-blobs-alice-us-central1".to_string()];
    st.resources.gcs_buckets_created = vec!["example-proj-jj-blobs-alice-us-central1".to_string()];
    save_state(tmp.path(), &st).unwrap();

    down_gcp_resources(
        &fake_gcloud,
        || Ok(fake_kubectl.clone()),
        tmp.path(),
        &mut st,
        true,
        Vec::new(),
    )
    .unwrap();

    let calls = fs::read_to_string(&calls_log).unwrap();
    assert!(
        calls.contains("gcloud spanner databases delete jj-server-alice"),
        "expected alice database to be deleted, got:\n{calls}"
    );
    assert!(
        !calls.contains("gcloud spanner instances delete"),
        "must not delete shared Spanner instance while bob's database exists:\n{calls}"
    );
    assert!(
        st.compute_stopped,
        "state must stay retained with compute_stopped=true while created Spanner instance remains"
    );
    assert_eq!(
        st.resources.spanner_instance.as_deref(),
        Some("jj-server-dev")
    );
    assert!(st.resources.spanner_instance_created);
    assert!(st.resources.spanner_database.is_none());
    assert!(!st.resources.spanner_database_created);
    assert!(st.resources.gcs_buckets_created.is_empty());

    let persisted = load_state(tmp.path(), "alice")
        .unwrap()
        .expect("state file must be preserved while created Spanner instance remains");
    assert!(persisted.compute_stopped);
    assert_eq!(
        persisted.resources.spanner_instance.as_deref(),
        Some("jj-server-dev")
    );
    assert!(persisted.resources.spanner_instance_created);

    // Once the other environment's database is gone, a subsequent `down --purge` deletes the
    // instance and clears `compute_stopped` so `main` removes the state file.
    let fake_gcloud_empty = tmp.path().join("fake-gcloud-empty.sh");
    write_executable(
        &fake_gcloud_empty,
        &format!(
            "#!/bin/sh\necho \"gcloud $*\" >> \"{}\"\nexit 0\n",
            calls_log.display()
        ),
    );
    down_gcp_resources(
        &fake_gcloud_empty,
        || Ok(fake_kubectl.clone()),
        tmp.path(),
        &mut st,
        true,
        Vec::new(),
    )
    .unwrap();

    let calls = fs::read_to_string(&calls_log).unwrap();
    assert!(
        calls.contains("gcloud spanner instances delete jj-server-dev"),
        "expected follow-up purge to delete now-empty Spanner instance, got:\n{calls}"
    );
    assert!(!st.compute_stopped);
    assert!(st.resources.spanner_instance.is_none());
    assert!(!st.resources.spanner_instance_created);
    assert!(!st.resources.has_created_cloud_storage());
}

#[cfg(unix)]
#[test]
fn down_purge_converges_when_created_spanner_instance_was_deleted_out_of_band() {
    let _proc_guard = crate::lock_test_proc();
    let tmp = tempfile::tempdir().unwrap();
    let calls_log = tmp.path().join("calls.log");
    let fake_gcloud = tmp.path().join("fake-gcloud.sh");
    let fake_kubectl = tmp.path().join("fake-kubectl.sh");
    write_executable(
        &fake_gcloud,
        &format!(
            "#!/bin/sh\necho \"gcloud $*\" >> \"{}\"\ncase \"$*\" in\n  \"spanner databases list \"*)\n    echo \"ERROR: (gcloud.spanner.databases.list) NOT_FOUND: Instance not found: projects/example-proj/instances/jj-server-dev\" >&2\n    exit 1\n    ;;\n  \"spanner databases delete \"*)\n    echo \"ERROR: (gcloud.spanner.databases.delete) NOT_FOUND: Instance not found\" >&2\n    exit 1\n    ;;\n  *)\n    exit 0\n    ;;\nesac\n",
            calls_log.display()
        ),
    );
    write_executable(&fake_kubectl, "#!/bin/sh\nexit 0\n");

    let mut st = EnvState::new(
        "alice",
        "cloud-run",
        "gcloud",
        "stopped",
        None,
        AuthMode::GcloudIdentityToken,
    );
    st.project_id = Some("example-proj".to_string());
    st.compute_stopped = true;
    st.resources.spanner_instance = Some("jj-server-dev".to_string());
    st.resources.spanner_instance_created = true;
    st.resources.spanner_database = Some("jj-server-alice".to_string());
    st.resources.spanner_database_created = true;
    save_state(tmp.path(), &st).unwrap();

    down_gcp_resources(
        &fake_gcloud,
        || Ok(fake_kubectl.clone()),
        tmp.path(),
        &mut st,
        true,
        Vec::new(),
    )
    .unwrap();

    let calls = fs::read_to_string(&calls_log).unwrap();
    assert!(
        !calls.contains("gcloud spanner instances delete"),
        "should not attempt deleting an instance that `databases list` already reported NOT_FOUND:\n{calls}"
    );
    assert!(!st.compute_stopped);
    assert!(st.resources.spanner_instance.is_none());
    assert!(!st.resources.spanner_instance_created);
    assert!(st.resources.spanner_database.is_none());
    assert!(!st.resources.spanner_database_created);
    assert!(!st.resources.has_created_cloud_storage());

    let persisted = load_state(tmp.path(), "alice").unwrap().unwrap();
    assert!(persisted.resources.spanner_instance.is_none());
    assert!(!persisted.resources.spanner_instance_created);

    // Non-NOT_FOUND errors from `spanner databases list` must still surface as teardown failures.
    let fake_gcloud_perm = tmp.path().join("fake-gcloud-perm.sh");
    write_executable(
        &fake_gcloud_perm,
        "#!/bin/sh\necho \"ERROR: (gcloud.spanner.databases.list) PERMISSION_DENIED: caller lacks permission\" >&2\nexit 1\n",
    );
    let mut perm_st = EnvState::new(
        "bob",
        "cloud-run",
        "gcloud",
        "stopped",
        None,
        AuthMode::GcloudIdentityToken,
    );
    perm_st.project_id = Some("example-proj".to_string());
    perm_st.compute_stopped = true;
    perm_st.resources.spanner_instance = Some("jj-server-dev".to_string());
    perm_st.resources.spanner_instance_created = true;
    save_state(tmp.path(), &perm_st).unwrap();

    let err = down_gcp_resources(
        &fake_gcloud_perm,
        || Ok(fake_kubectl.clone()),
        tmp.path(),
        &mut perm_st,
        true,
        Vec::new(),
    )
    .unwrap_err();
    assert!(err.to_string().contains("PERMISSION_DENIED"), "err: {err}");
    assert!(perm_st.resources.spanner_instance_created);
}

#[cfg(unix)]
#[test]
fn down_preserves_remaining_state_when_delete_fails() {
    let _proc_guard = crate::lock_test_proc();
    let tmp = tempfile::tempdir().unwrap();
    let fake_gcloud = tmp.path().join("fake-gcloud.sh");
    let fake_kubectl = tmp.path().join("fake-kubectl.sh");
    write_executable(
        &fake_gcloud,
        "#!/bin/sh\ncase \"$*\" in\n  *--region=europe-west1*)\n    echo \"permission denied\" >&2\n    exit 1\n    ;;\n  *)\n    exit 0\n    ;;\nesac\n",
    );
    write_executable(&fake_kubectl, "#!/bin/sh\nexit 0\n");

    let mut st = EnvState::new(
        "alice",
        "cloud-run",
        "gcloud",
        "https://jj-server.a.run.app",
        None,
        AuthMode::GcloudIdentityToken,
    );
    st.project_id = Some("example-proj".to_string());
    st.resources.cloud_run_services = vec![
        "us-central1/jj-server-alice".to_string(),
        "europe-west1/jj-server-alice".to_string(),
    ];
    save_state(tmp.path(), &st).unwrap();

    let err = down_gcp_resources(
        &fake_gcloud,
        || Ok(fake_kubectl.clone()),
        tmp.path(),
        &mut st,
        false,
        Vec::new(),
    )
    .unwrap_err();
    assert!(
        err.to_string().contains("europe-west1/jj-server-alice")
            && err.to_string().contains("`cargo xtask down --env alice`"),
        "unexpected err: {err}"
    );

    let persisted = load_state(tmp.path(), "alice")
        .unwrap()
        .expect("state file must remain");
    assert_eq!(
        persisted.resources.cloud_run_services,
        vec!["europe-west1/jj-server-alice".to_string()]
    );
}

#[test]
fn manifests_and_dockerfile_follow_security_and_storage_invariants() {
    let root = workspace_root();

    let gke = fs::read_to_string(root.join("deploy/k8s/gcp/gke.yaml")).unwrap();
    assert!(gke.contains("type: ClusterIP"));
    assert!(!gke.contains("LoadBalancer"));
    assert!(gke.contains(
        "name: JJ_SERVER_AUTH_TOKEN_FILE\n              value: \"/etc/jj-server/auth/tokens\""
    ));
    assert!(!gke.contains("JJ_SERVER_ALLOW_UNAUTHENTICATED"));
    assert!(gke.contains("secretName: jj-server-auth"));
    assert!(gke.contains("defaultMode: 0440"));
    assert!(gke.contains(
        "      securityContext:\n        runAsNonRoot: true\n        runAsUser: 65532\n        runAsGroup: 65532\n        fsGroup: 65532"
    ));
    assert!(gke.contains("optional: false"));
    assert!(gke.contains("readOnly: true"));
    assert!(gke.contains("readOnlyRootFilesystem: true"));
    assert!(gke.contains("name: BLOB_STORE\n              value: \"gcs\""));

    let compose = fs::read_to_string(root.join("compose.yaml")).unwrap();
    let mut in_ports = false;
    let mut checked_ports = 0usize;
    for line in compose.lines() {
        let trimmed = line.trim();
        if trimmed == "ports:" {
            in_ports = true;
            continue;
        }
        if in_ports {
            if let Some(item) = trimmed.strip_prefix("- ") {
                let unquoted = item.trim_matches('"');
                assert!(
                    unquoted.starts_with("127.0.0.1:"),
                    "compose port binding must be loopback-bound: {trimmed}"
                );
                checked_ports += 1;
            } else if !trimmed.is_empty() && !trimmed.starts_with('#') {
                in_ports = false;
            }
        }
    }
    assert!(
        checked_ports >= 7,
        "expected at least 7 port bindings, got {checked_ports}"
    );
    assert!(compose.contains("GCS_PEER_BUCKETS: \"gs://blobs-ew1\""));
    assert!(compose.contains("GCS_PEER_BUCKETS: \"gs://blobs-uc1\""));
    assert!(compose.contains("STORE_TYPE: \"postgres\""));
    assert!(compose.contains("BLOB_STORE: \"s3\""));
    assert!(compose.contains("- SMOKE_PEER_SERVER_URL"));
    assert!(compose.contains("- JJ_SERVER_CLIENT_AUTH_TOKEN"));

    for rel in [
        "deploy/k8s/postgres.yaml",
        "deploy/k8s/spanner.yaml",
        "deploy/k8s/multiregion.yaml",
    ] {
        let body = fs::read_to_string(root.join(rel)).unwrap();
        assert!(
            body.contains("restartPolicy: Always"),
            "{rel} must set restartPolicy: Always"
        );
    }

    for (rel, expected_tmp_limit, expected_grpc_probe_ports) in [
        ("deploy/k8s/memory.yaml", Some("1Gi"), &[8080u16][..]),
        ("deploy/k8s/sqlite.yaml", Some("1Gi"), &[8080u16][..]),
        ("deploy/k8s/postgres.yaml", Some("1Gi"), &[8080u16][..]),
        ("deploy/k8s/spanner.yaml", Some("1Gi"), &[8080u16][..]),
        (
            "deploy/k8s/multiregion.yaml",
            Some("1Gi"),
            &[8081u16, 8082u16][..],
        ),
    ] {
        let body = fs::read_to_string(root.join(rel)).unwrap();
        assert!(
            body.contains("type: ClusterIP"),
            "{rel} must expose ClusterIP only"
        );
        assert!(
            !body.contains("NodePort") && !body.contains("LoadBalancer"),
            "{rel} must not use NodePort or LoadBalancer"
        );
        let host_ports = body
            .lines()
            .filter(|l| l.trim_start().starts_with("hostPort:"))
            .count();
        let loopback_ips = body
            .lines()
            .filter(|l| l.trim() == "hostIP: 127.0.0.1")
            .count();
        assert_eq!(
            host_ports, loopback_ips,
            "{rel} must set hostIP: 127.0.0.1 on every hostPort"
        );
        let readiness_probes = body
            .lines()
            .filter(|l| l.trim() == "readinessProbe:")
            .count();
        assert_eq!(
            readiness_probes,
            expected_grpc_probe_ports.len(),
            "{rel} must define a gRPC readinessProbe on every jj-server container"
        );
        for port in expected_grpc_probe_ports {
            assert!(
                body.contains(&format!(
                    "readinessProbe:\n        grpc:\n          port: {port}"
                )),
                "{rel} missing gRPC readinessProbe on port {port}"
            );
        }
        assert_readonly_containers_have_writable_tmp_emptydir(
            rel,
            &body,
            expected_tmp_limit,
            Some(("768", "1Gi", "1280Mi")),
        );
    }

    assert_readonly_containers_have_writable_tmp_emptydir(
        "deploy/k8s/gcp/gke.yaml",
        &gke,
        Some("2Gi"),
        Some(("1536", "2560Mi", "2560Mi")),
    );

    for rel in [
        "deploy/k8s/gcp/gke-substrate.yaml",
        "deploy/k8s/gcp/gke-substrate-postgres.yaml",
    ] {
        let body = fs::read_to_string(root.join(rel)).unwrap();
        assert!(body.contains("type: ClusterIP"), "{rel} must use ClusterIP");
        assert!(
            !body.contains("LoadBalancer") && !body.contains("NodePort"),
            "{rel} must not expose LoadBalancer or NodePort"
        );
        assert!(
            !body.contains("JJ_SERVER_ALLOW_UNAUTHENTICATED"),
            "{rel} must not enable unauthenticated binds"
        );
        assert!(body.contains("replicas: 4"), "{rel} must run 4 replicas");
        assert!(body.contains("readOnlyRootFilesystem: true"));
        assert!(body.contains("runAsUser: 65532"));
        assert!(body.contains("fsGroup: 65532"));
        assert!(body.contains("METRICS_LISTEN"));
        assert!(body.contains("0.0.0.0:50052"));
        assert!(body.contains("JJ_SERVER_AUTH_OIDC_ISSUER"));
        assert!(body.contains("JJ_SERVER_AUTH_K8S_TOKENREVIEW_URL"));
        assert!(body.contains("port: 50051"));
        assert!(body.contains("port: 50052"));
        assert_readonly_containers_have_writable_tmp_emptydir(
            rel,
            &body,
            Some("2Gi"),
            Some(("1536", "2560Mi", "2560Mi")),
        );
    }
    let gke_sub_pg =
        fs::read_to_string(root.join("deploy/k8s/gcp/gke-substrate-postgres.yaml")).unwrap();
    assert!(gke_sub_pg.contains("secretKeyRef:"));
    assert!(gke_sub_pg.contains("name: jj-server-postgres-app"));
    assert!(gke_sub_pg.contains("name: jj-server-s3-credentials"));
    let multiregion = fs::read_to_string(root.join("deploy/k8s/multiregion.yaml")).unwrap();
    assert!(multiregion.contains("value: \"gs://blobs-ew1\""));
    assert!(multiregion.contains("name: GCS_PEER_BUCKETS\n          value: \"gs://blobs-ew1\""));

    let dockerfile = fs::read_to_string(root.join("Dockerfile")).unwrap();
    assert!(!dockerfile.contains(".fingerprint/cc-*"));
    assert!(dockerfile.contains("target/release/build/jj-server*"));
    assert!(dockerfile.contains("target/release/.fingerprint/jj-server*"));
    assert!(dockerfile.contains("target/release/deps/libjj_server*"));
    assert!(dockerfile.contains("ENV STORE_TYPE=sqlite SQLITE_PATH=/data/jj_server.db\n"));
    assert!(!dockerfile.contains("BLOB_PATH=/data/blobs"));
}

fn yaml_indent(line: &str) -> usize {
    line.len() - line.trim_start_matches(' ').len()
}

fn parse_k8s_storage_mib(raw: &str) -> u64 {
    if let Some(gi) = raw.strip_suffix("Gi") {
        gi.parse::<u64>().unwrap() * 1024
    } else if let Some(mi) = raw.strip_suffix("Mi") {
        mi.parse::<u64>().unwrap()
    } else {
        panic!("unsupported Kubernetes storage quantity in test: {raw:?}");
    }
}

fn assert_readonly_containers_have_writable_tmp_emptydir(
    rel: &str,
    body: &str,
    expected_size_limit: Option<&str>,
    expected_spill_and_ephemeral: Option<(&str, &str, &str)>,
) {
    use std::collections::HashMap;

    let lines: Vec<&str> = body.lines().collect();
    let mut volumes: HashMap<String, (bool, Option<String>)> = HashMap::new();
    let mut i = 0;
    while i < lines.len() {
        let trimmed = lines[i].trim();
        if trimmed == "volumes:" {
            let vol_indent = yaml_indent(lines[i]);
            i += 1;
            let mut cur_name: Option<String> = None;
            let mut cur_empty_dir = false;
            let mut cur_limit: Option<String> = None;
            while i < lines.len() {
                let t = lines[i].trim();
                if t.is_empty() || t.starts_with('#') {
                    i += 1;
                    continue;
                }
                let ind = yaml_indent(lines[i]);
                if ind <= vol_indent || t == "---" {
                    break;
                }
                if let Some(name) = t.strip_prefix("- name:") {
                    if let Some(prev) = cur_name.take() {
                        volumes.insert(prev, (cur_empty_dir, cur_limit.take()));
                    }
                    cur_name = Some(name.trim().trim_matches('"').to_string());
                    cur_empty_dir = false;
                    cur_limit = None;
                } else if t.starts_with("emptyDir:") {
                    cur_empty_dir = true;
                } else if let Some(limit) = t.strip_prefix("sizeLimit:") {
                    cur_limit = Some(limit.trim().trim_matches('"').to_string());
                }
                i += 1;
            }
            if let Some(prev) = cur_name.take() {
                volumes.insert(prev, (cur_empty_dir, cur_limit.take()));
            }
            continue;
        }
        i += 1;
    }

    let mut ro_containers = 0usize;
    i = 0;
    while i < lines.len() {
        if lines[i].trim() == "containers:" {
            let c_indent = yaml_indent(lines[i]);
            let item_indent = c_indent + 2;
            i += 1;
            while i < lines.len() {
                let t = lines[i].trim();
                if t.is_empty() || t.starts_with('#') {
                    i += 1;
                    continue;
                }
                let ind = yaml_indent(lines[i]);
                if ind <= c_indent || t == "---" {
                    break;
                }
                if ind == item_indent && t.starts_with("- name:") {
                    let container_name = t
                        .strip_prefix("- name:")
                        .unwrap()
                        .trim()
                        .trim_matches('"')
                        .to_string();
                    let start = i;
                    i += 1;
                    while i < lines.len() {
                        let ct = lines[i].trim();
                        if ct.is_empty() || ct.starts_with('#') {
                            i += 1;
                            continue;
                        }
                        let cind = yaml_indent(lines[i]);
                        if cind <= c_indent
                            || ct == "---"
                            || (cind == item_indent && ct.starts_with("- "))
                        {
                            break;
                        }
                        i += 1;
                    }
                    let block = &lines[start..i];
                    if block
                        .iter()
                        .any(|l| l.trim() == "readOnlyRootFilesystem: true")
                    {
                        ro_containers += 1;
                        let mut tmp_vol_name: Option<String> = None;
                        let mut j = 0;
                        while j < block.len() {
                            if block[j].trim() == "volumeMounts:" {
                                let vm_indent = yaml_indent(block[j]);
                                j += 1;
                                let mut m_name: Option<String> = None;
                                let mut m_path: Option<String> = None;
                                let mut m_ro = false;
                                let flush =
                                    |m_name: &mut Option<String>,
                                     m_path: &mut Option<String>,
                                     m_ro: &mut bool,
                                     out: &mut Option<String>| {
                                        if m_path.as_deref() == Some("/tmp") {
                                            assert!(
                                                !*m_ro,
                                                "{rel} container '{container_name}' mounts /tmp readOnly: true"
                                            );
                                            *out = m_name.clone();
                                        }
                                        *m_name = None;
                                        *m_path = None;
                                        *m_ro = false;
                                    };
                                while j < block.len() {
                                    let mt = block[j].trim();
                                    if mt.is_empty() || mt.starts_with('#') {
                                        j += 1;
                                        continue;
                                    }
                                    if yaml_indent(block[j]) <= vm_indent {
                                        break;
                                    }
                                    if let Some(name) = mt.strip_prefix("- name:") {
                                        flush(
                                            &mut m_name,
                                            &mut m_path,
                                            &mut m_ro,
                                            &mut tmp_vol_name,
                                        );
                                        m_name = Some(name.trim().trim_matches('"').to_string());
                                    } else if let Some(path) = mt.strip_prefix("mountPath:") {
                                        m_path = Some(path.trim().trim_matches('"').to_string());
                                    } else if mt == "readOnly: true" {
                                        m_ro = true;
                                    }
                                    j += 1;
                                }
                                flush(&mut m_name, &mut m_path, &mut m_ro, &mut tmp_vol_name);
                                continue;
                            }
                            j += 1;
                        }
                        let vol_name = tmp_vol_name.unwrap_or_else(|| {
                            panic!(
                                "{rel} container '{container_name}' sets readOnlyRootFilesystem: true without a writable /tmp volumeMount"
                            )
                        });
                        let (is_empty_dir, size_limit) = volumes.get(&vol_name).unwrap_or_else(|| {
                            panic!(
                                "{rel} container '{container_name}' mounts /tmp from undefined volume '{vol_name}'"
                            )
                        });
                        assert!(
                            *is_empty_dir,
                            "{rel} /tmp volume '{vol_name}' must use emptyDir"
                        );
                        if let Some(expected) = expected_size_limit {
                            assert_eq!(
                                size_limit.as_deref(),
                                Some(expected),
                                "{rel} /tmp emptyDir volume '{vol_name}' must declare sizeLimit: {expected}"
                            );
                        }
                        if let Some((expected_budget_mb, expected_req, expected_lim)) =
                            expected_spill_and_ephemeral
                        {
                            let mut env_spill_dir: Option<String> = None;
                            let mut env_spill_budget: Option<String> = None;
                            let mut eph_req: Option<String> = None;
                            let mut eph_lim: Option<String> = None;

                            let mut k = 0;
                            while k < block.len() {
                                let bt = block[k].trim();
                                if bt == "env:" {
                                    let env_indent = yaml_indent(block[k]);
                                    k += 1;
                                    let mut cur_env_name: Option<String> = None;
                                    while k < block.len() {
                                        let et = block[k].trim();
                                        if et.is_empty() || et.starts_with('#') {
                                            k += 1;
                                            continue;
                                        }
                                        if yaml_indent(block[k]) <= env_indent {
                                            break;
                                        }
                                        if let Some(name) = et.strip_prefix("- name:") {
                                            cur_env_name =
                                                Some(name.trim().trim_matches('"').to_string());
                                        } else if let Some(val) = et.strip_prefix("value:") {
                                            let cleaned = val.trim().trim_matches('"').to_string();
                                            match cur_env_name.as_deref() {
                                                Some("SPILL_DIR") => env_spill_dir = Some(cleaned),
                                                Some("STREAM_SPILL_BUDGET_MB") => {
                                                    env_spill_budget = Some(cleaned)
                                                }
                                                _ => {}
                                            }
                                        }
                                        k += 1;
                                    }
                                    continue;
                                }
                                if bt == "resources:" {
                                    let res_indent = yaml_indent(block[k]);
                                    k += 1;
                                    let mut section: Option<&str> = None;
                                    while k < block.len() {
                                        let rt = block[k].trim();
                                        if rt.is_empty() || rt.starts_with('#') {
                                            k += 1;
                                            continue;
                                        }
                                        if yaml_indent(block[k]) <= res_indent {
                                            break;
                                        }
                                        if rt == "requests:" {
                                            section = Some("requests");
                                        } else if rt == "limits:" {
                                            section = Some("limits");
                                        } else if let Some(val) =
                                            rt.strip_prefix("ephemeral-storage:")
                                        {
                                            let cleaned = val.trim().trim_matches('"').to_string();
                                            match section {
                                                Some("requests") => eph_req = Some(cleaned),
                                                Some("limits") => eph_lim = Some(cleaned),
                                                _ => {}
                                            }
                                        }
                                        k += 1;
                                    }
                                    continue;
                                }
                                k += 1;
                            }

                            assert_eq!(
                                env_spill_dir.as_deref(),
                                Some("/tmp"),
                                "{rel} container '{container_name}' must set SPILL_DIR=/tmp"
                            );
                            assert_eq!(
                                env_spill_budget.as_deref(),
                                Some(expected_budget_mb),
                                "{rel} container '{container_name}' must set STREAM_SPILL_BUDGET_MB={expected_budget_mb}"
                            );
                            assert_eq!(
                                eph_req.as_deref(),
                                Some(expected_req),
                                "{rel} container '{container_name}' must set resources.requests.ephemeral-storage={expected_req}"
                            );
                            assert_eq!(
                                eph_lim.as_deref(),
                                Some(expected_lim),
                                "{rel} container '{container_name}' must set resources.limits.ephemeral-storage={expected_lim}"
                            );

                            let tmp_mib = parse_k8s_storage_mib(
                                size_limit
                                    .as_deref()
                                    .expect("tmp emptyDir must declare sizeLimit"),
                            );
                            let budget_mib: u64 = expected_budget_mb.parse().unwrap();
                            let req_mib = parse_k8s_storage_mib(expected_req);
                            let lim_mib = parse_k8s_storage_mib(expected_lim);
                            assert!(
                                budget_mib < tmp_mib,
                                "{rel} STREAM_SPILL_BUDGET_MB ({budget_mib}Mi) must stay strictly below /tmp sizeLimit ({tmp_mib}Mi)"
                            );
                            assert!(
                                req_mib >= tmp_mib && lim_mib > tmp_mib,
                                "{rel} ephemeral-storage request ({req_mib}Mi) / limit ({lim_mib}Mi) must cover /tmp sizeLimit ({tmp_mib}Mi)"
                            );
                        }
                    }
                    continue;
                }
                i += 1;
            }
            continue;
        }
        i += 1;
    }

    let total_ro_flags = body
        .lines()
        .filter(|l| l.trim() == "readOnlyRootFilesystem: true")
        .count();
    assert_eq!(
        ro_containers, total_ro_flags,
        "{rel}: parsed {ro_containers} readOnlyRootFilesystem containers but found {total_ro_flags} flags"
    );
    if expected_size_limit.is_some() {
        assert!(
            ro_containers > 0,
            "{rel}: expected at least one readOnlyRootFilesystem: true container"
        );
    }
}

#[cfg(unix)]
#[test]
fn substrate_actor_init_enforces_injective_repo_id_format() {
    let _proc_guard = crate::lock_test_proc();
    let root = workspace_root();
    let script = root.join("deploy/k8s/gcp/substrate-actor-init.sh");

    let syntax = Command::new("bash")
        .arg("-n")
        .arg(&script)
        .status()
        .unwrap();
    assert!(syntax.success(), "bash -n failed on {}", script.display());

    let tmp = tempfile::tempdir().unwrap();
    let args_log = tmp.path().join("jj-args.log");
    let fake_jj = tmp.path().join("fake-jj.sh");
    write_executable(
        &fake_jj,
        &format!(
            "#!/bin/sh\nprintf '%s\\n' \"$*\" >> \"{}\"\nexit 0\n",
            args_log.display()
        ),
    );
    let ws_dir = tmp.path().join("ws");
    let base_commit = "0123456789abcdef0123456789abcdef01234567";

    // Happy path: injective `<8-hex>_<atespace>_<actorName>` with `--flag=value`.
    let ok = Command::new("bash")
        .arg(&script)
        .env("JJ_BIN", &fake_jj)
        .env("WORKSPACE_DIR", &ws_dir)
        .env("JJ_SERVER_URL", "http://jj-server:50051")
        .env("JJ_SERVER_PROJECT_ID", "my-project.1")
        .env("ATESPACE", "team-alpha.1")
        .env("ACTOR_NAME", "coder-agent-7")
        .env("BASE_COMMIT", base_commit)
        .output()
        .unwrap();
    assert!(
        ok.status.success(),
        "expected happy path to succeed, stderr:\n{}",
        String::from_utf8_lossy(&ok.stderr)
    );
    let stdout = String::from_utf8_lossy(&ok.stdout);
    let repo_line = stdout
        .lines()
        .find_map(|l| l.strip_prefix("export REPO_ID="))
        .expect("stdout must export REPO_ID");
    let parts: Vec<&str> = repo_line.split('_').collect();
    assert_eq!(parts.len(), 3, "unexpected REPO_ID format: {repo_line}");
    assert_eq!(parts[0].len(), 8);
    assert!(parts[0].chars().all(|c| c.is_ascii_hexdigit()));
    assert_eq!(parts[1], "team-alpha.1");
    assert_eq!(parts[2], "coder-agent-7");
    let recorded = fs::read_to_string(&args_log).unwrap();
    assert!(
        recorded.contains(&format!(
            "server init --server=http://jj-server:50051 --project-id=my-project.1 --repo-id={repo_line}"
        )),
        "expected `=`-separated flags in jj server init, got:\n{recorded}"
    );
    assert!(
        recorded.contains(&format!(
            "--repository={} new {base_commit}",
            ws_dir.display()
        )),
        "expected substrate-actor-init.sh to check out BASE_COMMIT via `jj new`, got:\n{recorded}"
    );

    // Helper for expected failures.
    let run_expect_fail = |project: &str, atespace: Option<&str>, actor: &str| {
        let mut cmd = Command::new("bash");
        cmd.arg(&script)
            .env("JJ_BIN", &fake_jj)
            .env("WORKSPACE_DIR", &ws_dir)
            .env("JJ_SERVER_URL", "http://jj-server:50051")
            .env("JJ_SERVER_PROJECT_ID", project)
            .env("ACTOR_NAME", actor)
            .env("BASE_COMMIT", base_commit);
        match atespace {
            Some(v) => {
                cmd.env("ATESPACE", v);
            }
            None => {
                cmd.env_remove("ATESPACE");
            }
        }
        let out = cmd.output().unwrap();
        assert!(
            !out.status.success(),
            "expected failure for project={project:?} atespace={atespace:?} actor={actor:?}"
        );
        String::from_utf8_lossy(&out.stderr).into_owned()
    };

    // Missing or empty ATESPACE fails closed.
    assert!(run_expect_fail("proj", None, "coder-1").contains("ATESPACE"));
    assert!(run_expect_fail("proj", Some(""), "coder-1").contains("ATESPACE"));

    // Underscores or leading punctuation in ATESPACE / ACTOR_NAME rejected.
    assert!(run_expect_fail("proj", Some("bad_space"), "coder-1").contains("ATESPACE"));
    assert!(run_expect_fail("proj", Some("-leading"), "coder-1").contains("ATESPACE"));
    assert!(run_expect_fail("proj", Some("space"), "bad_actor").contains("ACTOR_NAME"));
    assert!(run_expect_fail("proj", Some("space"), ".dot").contains("ACTOR_NAME"));

    // Invalid JJ_SERVER_PROJECT_ID rejected ('.', '..', or invalid chars).
    assert!(run_expect_fail(".", Some("space"), "coder-1").contains("JJ_SERVER_PROJECT_ID"));
    assert!(run_expect_fail("..", Some("space"), "coder-1").contains("JJ_SERVER_PROJECT_ID"));
    assert!(run_expect_fail("bad/proj", Some("space"), "coder-1").contains("JJ_SERVER_PROJECT_ID"));

    // Non-ASCII characters rejected even under UTF-8 locales (LC_ALL=C validation).
    assert!(run_expect_fail("proj", Some("space"), "café").contains("ACTOR_NAME"));
    assert!(run_expect_fail("proj", Some("späce"), "coder-1").contains("ATESPACE"));

    // Combined REPO_ID exceeding 128 bytes rejected with explicit limit error.
    let long_space = "a".repeat(60);
    let long_actor = "b".repeat(60); // 8 + 1 + 60 + 1 + 60 = 130 > 128
    let err = run_expect_fail("proj", Some(&long_space), &long_actor);
    assert!(
        err.contains("128-byte"),
        "expected explicit 128-byte limit error, got: {err}"
    );
}

#[cfg(unix)]
#[test]
fn locate_kubectl_validates_explicit_and_candidate_binaries() {
    use std::os::unix::fs::PermissionsExt;

    let _proc_guard = crate::lock_test_proc();
    let tmp = tempfile::tempdir().unwrap();
    let fake_kubectl = tmp.path().join("fake-kubectl.sh");
    write_executable(
        &fake_kubectl,
        "#!/bin/sh\n[ \"$1\" = \"version\" ] && [ \"$2\" = \"--client\" ] && exit 0\nexit 1\n",
    );

    let explicit_str = fake_kubectl.to_string_lossy().into_owned();
    assert_eq!(
        try_locate_kubectl_with(Some(&explicit_str), &[]).unwrap(),
        Some(fake_kubectl.clone())
    );
    assert_eq!(
        locate_kubectl_with(Some(&explicit_str), &[]).unwrap(),
        fake_kubectl
    );

    // Missing path is rejected by both `try_locate_kubectl_with` and `locate_kubectl_with`.
    let missing = tmp.path().join("no-such-kubectl");
    let missing_err = try_locate_kubectl_with(Some(&missing.to_string_lossy()), &[]).unwrap_err();
    assert!(
        missing_err.to_string().contains("KUBECTL_BIN")
            && missing_err.to_string().contains("missing"),
        "unexpected missing err: {missing_err}"
    );
    assert!(locate_kubectl_with(Some(&missing.to_string_lossy()), &[]).is_err());

    // Directory path is rejected.
    let dir_err = try_locate_kubectl_with(Some(&tmp.path().to_string_lossy()), &[]).unwrap_err();
    assert!(
        dir_err.to_string().contains("KUBECTL_BIN") && dir_err.to_string().contains("directory"),
        "unexpected dir err: {dir_err}"
    );
    assert!(locate_kubectl_with(Some(&tmp.path().to_string_lossy()), &[]).is_err());

    // Non-executable regular file (0o644) is rejected on Unix.
    let non_exec = tmp.path().join("non-exec-kubectl");
    fs::write(&non_exec, "#!/bin/sh\nexit 0\n").unwrap();
    fs::set_permissions(&non_exec, fs::Permissions::from_mode(0o644)).unwrap();
    let non_exec_err = try_locate_kubectl_with(Some(&non_exec.to_string_lossy()), &[]).unwrap_err();
    assert!(
        non_exec_err.to_string().contains("KUBECTL_BIN")
            && non_exec_err.to_string().contains("non-executable"),
        "unexpected non-exec err: {non_exec_err}"
    );
    assert!(locate_kubectl_with(Some(&non_exec.to_string_lossy()), &[]).is_err());

    // Blank explicit env falls through to candidate probing.
    assert_eq!(
        try_locate_kubectl_with(Some("   "), &[explicit_str.as_str()]).unwrap(),
        Some(fake_kubectl.clone())
    );
    assert_eq!(
        locate_kubectl_with(Some("   "), &[explicit_str.as_str()]).unwrap(),
        fake_kubectl
    );

    // Absent from PATH with no explicit override returns Ok(None) for try_locate_kubectl_with and
    // Err for locate_kubectl_with.
    assert_eq!(
        try_locate_kubectl_with(None, &["definitely-not-a-kubectl-binary-xyz"]).unwrap(),
        None
    );
    assert_eq!(
        try_locate_kubectl_with(Some("   "), &["definitely-not-a-kubectl-binary-xyz"]).unwrap(),
        None
    );
    assert!(locate_kubectl_with(None, &["definitely-not-a-kubectl-binary-xyz"]).is_err());

    // `locate_gcloud_with` applies the same explicit executable validation for `GCLOUD_BIN`.
    assert_eq!(
        locate_gcloud_with(Some(&explicit_str), &[]).unwrap(),
        fake_kubectl
    );
    let gcloud_missing_err = locate_gcloud_with(Some(&missing.to_string_lossy()), &[]).unwrap_err();
    assert!(
        gcloud_missing_err.to_string().contains("GCLOUD_BIN")
            && gcloud_missing_err.to_string().contains("missing"),
        "unexpected GCLOUD_BIN missing err: {gcloud_missing_err}"
    );
    let gcloud_dir_err = locate_gcloud_with(Some(&tmp.path().to_string_lossy()), &[]).unwrap_err();
    assert!(
        gcloud_dir_err.to_string().contains("GCLOUD_BIN")
            && gcloud_dir_err.to_string().contains("directory"),
        "unexpected GCLOUD_BIN dir err: {gcloud_dir_err}"
    );
    let gcloud_non_exec_err =
        locate_gcloud_with(Some(&non_exec.to_string_lossy()), &[]).unwrap_err();
    assert!(
        gcloud_non_exec_err.to_string().contains("GCLOUD_BIN")
            && gcloud_non_exec_err.to_string().contains("non-executable"),
        "unexpected GCLOUD_BIN non-exec err: {gcloud_non_exec_err}"
    );
}

#[cfg(unix)]
#[test]
fn ensure_gke_workload_absent_blocks_existing_resources_and_fails_closed() {
    let _proc_guard = crate::lock_test_proc();
    let tmp = tempfile::tempdir().unwrap();
    let ctx = "gke_example-proj_us-central1_jj-server-cluster";

    // Both deployment and auth Secret absent -> passes and invokes expected kubectl args.
    let calls_log = tmp.path().join("absent-calls.log");
    let kubectl_absent = tmp.path().join("kubectl-absent.sh");
    write_executable(
        &kubectl_absent,
        &format!(
            "#!/bin/sh\necho \"$*\" >> \"{}\"\necho 'Error from server (NotFound): resource not found' >&2\nexit 1\n",
            calls_log.display()
        ),
    );
    ensure_gke_workload_absent(&kubectl_absent, ctx).unwrap();
    let calls = fs::read_to_string(&calls_log).unwrap();
    assert!(
        calls.contains(&format!(
            "--context {ctx} --namespace default get deployment jj-server"
        )),
        "expected deployment check, got:\n{calls}"
    );
    assert!(
        calls.contains(&format!(
            "--context {ctx} --namespace default get secret jj-server-auth"
        )),
        "expected secret check, got:\n{calls}"
    );

    // Existing Deployment blocks deploy with actionable delete command.
    let kubectl_has_deploy = tmp.path().join("kubectl-has-deploy.sh");
    write_executable(
        &kubectl_has_deploy,
        "#!/bin/sh\ncase \"$*\" in\n  *\"get deployment jj-server\"*)\n    echo 'NAME READY'\n    exit 0\n    ;;\n  *)\n    echo 'Error from server (NotFound): secrets \"jj-server-auth\" not found' >&2\n    exit 1\n    ;;\nesac\n",
    );
    let err = ensure_gke_workload_absent(&kubectl_has_deploy, ctx).unwrap_err();
    assert!(
        err.to_string().contains("deployment jj-server")
            && err.to_string().contains(&format!(
                "kubectl --context {ctx} --namespace default delete deployment jj-server"
            )),
        "unexpected deployment-exists error: {err}"
    );

    // Absent Deployment but existing Secret blocks deploy so Secret is never silently rotated.
    let kubectl_has_secret = tmp.path().join("kubectl-has-secret.sh");
    write_executable(
        &kubectl_has_secret,
        "#!/bin/sh\ncase \"$*\" in\n  *\"get secret jj-server-auth\"*)\n    echo 'NAME TYPE'\n    exit 0\n    ;;\n  *)\n    echo 'Error from server (NotFound): deployments.apps \"jj-server\" not found' >&2\n    exit 1\n    ;;\nesac\n",
    );
    let err = ensure_gke_workload_absent(&kubectl_has_secret, ctx).unwrap_err();
    assert!(
        err.to_string().contains("secret jj-server-auth")
            && err.to_string().contains(&format!(
                "kubectl --context {ctx} --namespace default delete secret jj-server-auth"
            )),
        "unexpected secret-exists error: {err}"
    );

    // Non-NotFound failures (RBAC Forbidden, missing context, missing auth plugin) fail closed.
    for (idx, stderr_msg) in [
        "Error from server (Forbidden): deployments.apps \"jj-server\" is forbidden",
        "error: context \"gke_example-proj_us-central1_jj-server-cluster\" does not exist",
        "Unable to connect to the server: getting credentials: exec: executable gke-gcloud-auth-plugin not found",
    ]
    .iter()
    .enumerate()
    {
        let kubectl_err = tmp.path().join(format!("kubectl-err-{idx}.sh"));
        write_executable(
            &kubectl_err,
            &format!("#!/bin/sh\necho '{}' >&2\nexit 1\n", stderr_msg),
        );
        let err = ensure_gke_workload_absent(&kubectl_err, ctx).unwrap_err();
        assert!(
            err.to_string().contains(stderr_msg),
            "expected fail-closed error containing {stderr_msg:?}, got: {err}"
        );
    }
}

#[cfg(unix)]
#[test]
fn down_gcp_honors_kubectl_bin_and_skips_kubectl_for_non_gke() {
    let _proc_guard = crate::lock_test_proc();
    let tmp = tempfile::tempdir().unwrap();
    let calls_log = tmp.path().join("down-calls.log");
    let fake_gcloud = tmp.path().join("fake-gcloud.sh");
    let fake_kubectl = tmp.path().join("custom-kubectl.sh");
    write_executable(
        &fake_gcloud,
        &format!(
            "#!/bin/sh\necho \"gcloud $*\" >> \"{}\"\nexit 0\n",
            calls_log.display()
        ),
    );
    write_executable(
        &fake_kubectl,
        &format!(
            "#!/bin/sh\necho \"custom-kubectl $*\" >> \"{}\"\nexit 0\n",
            calls_log.display()
        ),
    );
    let gcloud_str = fake_gcloud.to_string_lossy().into_owned();
    let kubectl_str = fake_kubectl.to_string_lossy().into_owned();

    // GKE state resolves KUBECTL_BIN and runs the custom kubectl binary.
    let manifest_path = tmp.path().join("rendered-gke.yaml");
    fs::write(&manifest_path, "kind: Deployment\n").unwrap();
    let mut gke_st = EnvState::new(
        "gke-env",
        "gke",
        "gcloud",
        "http://127.0.0.1:8080",
        None,
        AuthMode::None,
    );
    gke_st.project_id = Some("example-proj".to_string());
    gke_st.resources.gke_cluster = Some("preexisting-cluster".to_string());
    gke_st.resources.gke_region = Some("us-central1".to_string());
    gke_st.resources.kube_context =
        Some("gke_example-proj_us-central1_preexisting-cluster".to_string());
    gke_st.resources.kube_manifest = Some(manifest_path.display().to_string());
    gke_st.resources.gke_auth_secret = Some(GKE_AUTH_SECRET_NAME.to_string());
    save_state(tmp.path(), &gke_st).unwrap();

    down_gcp_with(
        tmp.path(),
        &mut gke_st,
        false,
        || locate_gcloud_with(Some(&gcloud_str), &[]),
        || locate_kubectl_with(Some(&kubectl_str), &[]),
    )
    .unwrap();

    let calls = fs::read_to_string(&calls_log).unwrap();
    assert!(
        calls.contains(
            "custom-kubectl --context gke_example-proj_us-central1_preexisting-cluster --namespace default delete --ignore-not-found -f"
        ),
        "expected custom KUBECTL_BIN to delete manifest, got:\n{calls}"
    );
    assert!(
        calls.contains(
            "custom-kubectl --context gke_example-proj_us-central1_preexisting-cluster --namespace default delete --ignore-not-found secret jj-server-auth"
        ),
        "expected custom KUBECTL_BIN to delete auth secret, got:\n{calls}"
    );
    assert!(gke_st.resources.kube_manifest.is_none());
    assert!(gke_st.resources.gke_auth_secret.is_none());

    // Missing KUBECTL_BIN fails when GKE resources are recorded.
    let mut secret_only = EnvState::new(
        "gke-secret-only",
        "gke",
        "gcloud",
        "http://127.0.0.1:8080",
        None,
        AuthMode::None,
    );
    secret_only.project_id = Some("example-proj".to_string());
    secret_only.resources.gke_auth_secret = Some(GKE_AUTH_SECRET_NAME.to_string());
    let missing_kubectl = tmp.path().join("missing-kubectl");
    let missing_kubectl_str = missing_kubectl.to_string_lossy().into_owned();
    let err = down_gcp_with(
        tmp.path(),
        &mut secret_only,
        false,
        || locate_gcloud_with(Some(&gcloud_str), &[]),
        || locate_kubectl_with(Some(&missing_kubectl_str), &[]),
    )
    .unwrap_err();
    assert!(
        err.to_string().contains("KUBECTL_BIN"),
        "expected KUBECTL_BIN error, got: {err}"
    );

    // Cloud Run and GCE states never call locate_kubectl.
    let mut cr_st = EnvState::new(
        "cr-env",
        "cloud-run",
        "gcloud",
        "https://jj-server.a.run.app",
        None,
        AuthMode::GcloudIdentityToken,
    );
    cr_st.project_id = Some("example-proj".to_string());
    cr_st.resources.cloud_run_services = vec!["us-central1/jj-server-cr-env".to_string()];
    save_state(tmp.path(), &cr_st).unwrap();
    down_gcp_with(
        tmp.path(),
        &mut cr_st,
        false,
        || locate_gcloud_with(Some(&gcloud_str), &[]),
        || Err("locate_kubectl must not be called for Cloud Run".into()),
    )
    .unwrap();

    let mut gce_st = EnvState::new(
        "gce-env",
        "gce",
        "gcloud",
        "http://127.0.0.1:8080",
        None,
        AuthMode::None,
    );
    gce_st.project_id = Some("example-proj".to_string());
    gce_st.resources.gce_instances =
        vec!["us-central1-a/jj-server-gce-env-us-central1".to_string()];
    save_state(tmp.path(), &gce_st).unwrap();
    down_gcp_with(
        tmp.path(),
        &mut gce_st,
        false,
        || locate_gcloud_with(Some(&gcloud_str), &[]),
        || Err("locate_kubectl must not be called for GCE".into()),
    )
    .unwrap();
}

#[cfg(unix)]
#[test]
fn down_purge_on_created_gke_cluster_succeeds_without_kubectl() {
    let _proc_guard = crate::lock_test_proc();
    let tmp = tempfile::tempdir().unwrap();
    let calls_log = tmp.path().join("purge-gke-no-kubectl.log");
    let fake_gcloud = tmp.path().join("fake-gcloud.sh");
    write_executable(
        &fake_gcloud,
        &format!(
            "#!/bin/sh\necho \"gcloud $*\" >> \"{}\"\nexit 0\n",
            calls_log.display()
        ),
    );
    let gcloud_str = fake_gcloud.to_string_lossy().into_owned();
    let manifest_path = tmp.path().join("rendered-gke.yaml");
    fs::write(&manifest_path, "kind: Deployment\n").unwrap();

    let mut st = EnvState::new(
        "gke-created",
        "gke",
        "gcloud",
        "http://127.0.0.1:8080",
        None,
        AuthMode::None,
    );
    st.project_id = Some("example-proj".to_string());
    st.resources.gke_cluster = Some("jj-server-cluster-gke-created".to_string());
    st.resources.gke_region = Some("us-central1".to_string());
    st.resources.gke_cluster_created = true;
    st.resources.kube_context =
        Some("gke_example-proj_us-central1_jj-server-cluster-gke-created".to_string());
    st.resources.kube_manifest = Some(manifest_path.display().to_string());
    st.resources.gke_auth_secret = Some(GKE_AUTH_SECRET_NAME.to_string());
    st.resources.gcs_buckets = vec!["example-proj-jj-blobs-gke-created-us-central1".to_string()];
    st.resources.gcs_buckets_created =
        vec!["example-proj-jj-blobs-gke-created-us-central1".to_string()];
    st.resources.spanner_instance = Some("jj-server-dev".to_string());
    st.resources.spanner_instance_created = true;
    st.resources.spanner_database = Some("jj-server-gke-created".to_string());
    st.resources.spanner_database_created = true;
    save_state(tmp.path(), &st).unwrap();

    down_gcp_with(
        tmp.path(),
        &mut st,
        true,
        || locate_gcloud_with(Some(&gcloud_str), &[]),
        || Err("kubectl is not installed".into()),
    )
    .unwrap();

    let calls = fs::read_to_string(&calls_log).unwrap();
    assert!(
        calls.contains("gcloud container clusters delete jj-server-cluster-gke-created"),
        "expected GKE cluster deletion, got:\n{calls}"
    );
    assert!(
        calls.contains(
            "gcloud storage rm --recursive gs://example-proj-jj-blobs-gke-created-us-central1"
        ),
        "expected Cloud Storage bucket deletion, got:\n{calls}"
    );
    assert!(
        calls.contains("gcloud spanner databases delete jj-server-gke-created"),
        "expected Spanner database deletion, got:\n{calls}"
    );
    assert!(
        calls.contains("gcloud spanner instances delete jj-server-dev"),
        "expected Spanner instance deletion, got:\n{calls}"
    );
    assert!(st.resources.kube_manifest.is_none());
    assert!(st.resources.gke_auth_secret.is_none());
    assert!(!st.resources.has_created_cloud_storage());
    assert!(!st.compute_stopped);
}

#[cfg(unix)]
#[test]
fn down_purge_still_deletes_storage_when_kubectl_resolution_fails() {
    let _proc_guard = crate::lock_test_proc();
    let tmp = tempfile::tempdir().unwrap();
    let calls_log = tmp.path().join("purge-storage-without-kubectl.log");
    let fake_gcloud = tmp.path().join("fake-gcloud.sh");
    write_executable(
        &fake_gcloud,
        &format!(
            "#!/bin/sh\necho \"gcloud $*\" >> \"{}\"\nexit 0\n",
            calls_log.display()
        ),
    );
    let gcloud_str = fake_gcloud.to_string_lossy().into_owned();
    let manifest_path = tmp.path().join("rendered-gke.yaml");
    fs::write(&manifest_path, "kind: Deployment\n").unwrap();

    let mut st = EnvState::new(
        "gke-preexisting",
        "gke",
        "gcloud",
        "http://127.0.0.1:8080",
        None,
        AuthMode::None,
    );
    st.project_id = Some("example-proj".to_string());
    st.resources.gke_cluster = Some("preexisting-cluster".to_string());
    st.resources.gke_region = Some("us-central1".to_string());
    st.resources.gke_cluster_created = false;
    st.resources.kube_context =
        Some("gke_example-proj_us-central1_preexisting-cluster".to_string());
    st.resources.kube_manifest = Some(manifest_path.display().to_string());
    st.resources.gke_auth_secret = Some(GKE_AUTH_SECRET_NAME.to_string());
    st.resources.gcs_buckets =
        vec!["example-proj-jj-blobs-gke-preexisting-us-central1".to_string()];
    st.resources.gcs_buckets_created =
        vec!["example-proj-jj-blobs-gke-preexisting-us-central1".to_string()];
    st.resources.spanner_instance = Some("jj-server-dev".to_string());
    st.resources.spanner_database = Some("jj-server-gke-preexisting".to_string());
    st.resources.spanner_database_created = true;
    save_state(tmp.path(), &st).unwrap();

    let err = down_gcp_with(
        tmp.path(),
        &mut st,
        true,
        || locate_gcloud_with(Some(&gcloud_str), &[]),
        || Err("kubectl not found on PATH".into()),
    )
    .unwrap_err();
    assert!(
        err.to_string().contains("kubectl not found on PATH")
            && err
                .to_string()
                .contains("`cargo xtask down --env gke-preexisting --purge`"),
        "expected kubectl error and env+purge rerun hint, got: {err}"
    );

    let calls = fs::read_to_string(&calls_log).unwrap();
    assert!(
        calls.contains(
            "gcloud storage rm --recursive gs://example-proj-jj-blobs-gke-preexisting-us-central1"
        ),
        "expected Cloud Storage bucket deletion even when kubectl is missing, got:\n{calls}"
    );
    assert!(
        calls.contains("gcloud spanner databases delete jj-server-gke-preexisting"),
        "expected Spanner database deletion even when kubectl is missing, got:\n{calls}"
    );
    assert!(st.resources.gcs_buckets_created.is_empty());
    assert!(!st.resources.spanner_database_created);
    assert!(st.resources.kube_manifest.is_some());
    assert!(st.resources.gke_auth_secret.is_some());
}

#[test]
fn teardown_result_formats_rerun_command_with_env_and_purge_flags() {
    let tmp = tempfile::tempdir().unwrap();
    let default_st = EnvState::new(
        "default",
        "cloud-run",
        "gcloud",
        "https://jj-server.a.run.app",
        None,
        AuthMode::GcloudIdentityToken,
    );
    let staging_st = EnvState::new(
        "staging",
        "cloud-run",
        "gcloud",
        "https://jj-server.a.run.app",
        None,
        AuthMode::GcloudIdentityToken,
    );

    assert!(teardown_result(tmp.path(), &default_st, false, Vec::new()).is_ok());

    let default_no_purge =
        teardown_result(tmp.path(), &default_st, false, vec!["boom".to_string()]).unwrap_err();
    assert!(
        default_no_purge.to_string().contains("`cargo xtask down`"),
        "unexpected err: {default_no_purge}"
    );

    let default_purge =
        teardown_result(tmp.path(), &default_st, true, vec!["boom".to_string()]).unwrap_err();
    assert!(
        default_purge
            .to_string()
            .contains("`cargo xtask down --purge`"),
        "unexpected err: {default_purge}"
    );

    let staging_no_purge =
        teardown_result(tmp.path(), &staging_st, false, vec!["boom".to_string()]).unwrap_err();
    assert!(
        staging_no_purge
            .to_string()
            .contains("`cargo xtask down --env staging`"),
        "unexpected err: {staging_no_purge}"
    );

    let staging_purge =
        teardown_result(tmp.path(), &staging_st, true, vec!["boom".to_string()]).unwrap_err();
    assert!(
        staging_purge
            .to_string()
            .contains("`cargo xtask down --env staging --purge`"),
        "unexpected err: {staging_purge}"
    );
}

#[cfg(unix)]
#[test]
fn deploy_gce_vm_uses_cos_startup_script_with_secret_manager_in_iap_and_public_ip_modes() {
    let _proc_guard = crate::lock_test_proc();
    let tmp = tempfile::tempdir().unwrap();
    let calls_log = tmp.path().join("gcloud-calls.log");
    let script_capture = tmp.path().join("captured-startup-script.sh");
    let script_mode_capture = tmp.path().join("captured-script-mode.txt");
    let fake_gcloud = tmp.path().join("fake-gcloud.sh");
    write_executable(
        &fake_gcloud,
        &format!(
            r#"#!/bin/sh
echo "$*" >> "{calls}"
for arg in "$@"; do
  case "$arg" in
    --metadata-from-file=startup-script=*)
      path="${{arg#--metadata-from-file=startup-script=}}"
      cp "$path" "{capture}"
      (stat -c '%a' "$path" 2>/dev/null || stat -f '%Lp' "$path") > "{mode}"
      ;;
  esac
done
case "$*" in
  "compute instances describe "*)
    echo "203.0.113.99"
    ;;
esac
exit 0
"#,
            calls = calls_log.display(),
            capture = script_capture.display(),
            mode = script_mode_capture.display()
        ),
    );

    let pinned_img = "us-central1-docker.pkg.dev/proj-a/jj-server/jj-server@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";

    // Blank, path-traversal, or control-char secret names fail closed before calling gcloud.
    for bad_secret in [
        "",
        "   ",
        "../other",
        "secret\nJJ_SERVER_ALLOW_UNAUTHENTICATED=true",
        "secret'quote",
    ] {
        assert!(
            deploy_gce_vm(
                &fake_gcloud,
                "proj-a",
                "us-central1",
                "us-central1-a",
                "jj-server-alice-us-central1",
                "jj-server-alice-server",
                pinned_img,
                "jj-server-sa@proj-a.iam.gserviceaccount.com",
                "projects/proj-a/instances/jj-server-dev/databases/jj-server-alice",
                "gs://proj-a-jj-blobs-alice-us-central1",
                None,
                false,
                bad_secret,
            )
            .is_err(),
            "expected bad secret name {bad_secret:?} to be rejected"
        );
    }
    assert!(!calls_log.exists());

    // Default private IAP mode: uses `instances create` + COS + startup-script + `--no-address`.
    let iap_ip = deploy_gce_vm(
        &fake_gcloud,
        "proj-a",
        "us-central1",
        "us-central1-a",
        "jj-server-alice-us-central1",
        "jj-server-alice-server",
        pinned_img,
        "jj-server-sa@proj-a.iam.gserviceaccount.com",
        "projects/proj-a/instances/jj-server-dev/databases/jj-server-alice",
        "gs://proj-a-jj-blobs-alice-us-central1",
        Some("gs://proj-a-jj-blobs-alice-europe-west1"),
        false,
        "jj-server-alice-auth-token",
    )
    .unwrap();
    assert_eq!(iap_ip, "");

    let iap_calls = fs::read_to_string(&calls_log).unwrap();
    let iap_script = fs::read_to_string(&script_capture).unwrap();
    assert!(
        iap_calls.contains(
            "compute networks subnets update default --region=us-central1 --project=proj-a --enable-private-ip-google-access"
        ),
        "expected private IP Google access update in IAP mode:\n{iap_calls}"
    );
    assert!(
        iap_calls.contains("compute instances create jj-server-alice-us-central1"),
        "expected `compute instances create`:\n{iap_calls}"
    );
    assert!(
        !iap_calls.contains("create-with-container"),
        "must never call deprecated `create-with-container`:\n{iap_calls}"
    );
    assert!(
        iap_calls.contains("--image-family=cos-stable")
            && iap_calls.contains("--image-project=cos-cloud"),
        "expected COS image family/project flags:\n{iap_calls}"
    );
    assert!(
        iap_calls.contains("--scopes=https://www.googleapis.com/auth/cloud-platform"),
        "expected cloud-platform scope allowing Secret Manager access:\n{iap_calls}"
    );
    assert!(
        iap_calls.contains("--metadata-from-file=startup-script="),
        "expected `--metadata-from-file=startup-script=`:\n{iap_calls}"
    );
    assert!(
        iap_calls.contains("--no-address"),
        "expected --no-address in IAP mode:\n{iap_calls}"
    );
    assert!(
        !iap_calls.contains("JJ_SERVER_ALLOW_UNAUTHENTICATED"),
        "GCE must never enable unauthenticated mode:\n{iap_calls}"
    );
    assert_eq!(
        fs::read_to_string(&script_mode_capture).unwrap().trim(),
        "600"
    );
    assert!(
        !iap_calls.contains("compute instances describe"),
        "IAP mode must not query external natIP:\n{iap_calls}"
    );

    // Validate captured startup script syntax and security/runtime invariants.
    let bash_check = Command::new("bash")
        .arg("-n")
        .arg(&script_capture)
        .status()
        .unwrap();
    assert!(
        bash_check.success(),
        "bash -n failed on generated startup script:\n{iap_script}"
    );
    assert!(iap_script.starts_with("#!/bin/bash\nset -euo pipefail\n"));
    assert!(iap_script.contains("install -d -m 0700 /run/jj-server"));
    assert!(iap_script.contains(
        "'http://metadata.google.internal/computeMetadata/v1/instance/service-accounts/default/token'"
    ));
    assert!(iap_script.contains(
        "'https://secretmanager.googleapis.com/v1/projects/proj-a/secrets/jj-server-alice-auth-token/versions/latest:access'"
    ));
    assert!(
        iap_script.contains("-K -"),
        "access token must be passed via curl stdin config (-K -), not argv:\n{iap_script}"
    );
    assert!(
        iap_script.contains("if [ -z \"$ACCESS_TOKEN\" ]; then")
            && iap_script.contains("if [ -z \"$SECRET_B64\" ]; then")
            && iap_script.contains("if [ -z \"$AUTH_TOKEN\" ]; then"),
        "startup script must fail closed on empty metadata token, secret payload, or decoded token:\n{iap_script}"
    );
    assert!(iap_script.contains("chmod 0600 /run/jj-server/env.tmp"));
    assert!(iap_script.contains("mv -f /run/jj-server/env.tmp /run/jj-server/env"));
    assert!(iap_script.contains("HOST=0.0.0.0\n"));
    assert!(iap_script.contains("PORT=8080\n"));
    assert!(iap_script.contains("STORE_TYPE=spanner\n"));
    assert!(iap_script.contains("BLOB_STORE=gcs\n"));
    assert!(iap_script.contains(
        "SPANNER_DATABASE=projects/proj-a/instances/jj-server-dev/databases/jj-server-alice\n"
    ));
    assert!(iap_script.contains("GCS_BUCKET=gs://proj-a-jj-blobs-alice-us-central1\n"));
    assert!(iap_script.contains("GCS_PEER_BUCKETS=gs://proj-a-jj-blobs-alice-europe-west1\n"));
    assert!(
        iap_script.contains("printf 'JJ_SERVER_AUTH_TOKEN=%s\\n' \"$AUTH_TOKEN\"\n"),
        "startup script must write fetched token via bash builtin printf:\n{iap_script}"
    );
    assert!(
        !iap_script.contains("JJ_SERVER_AUTH_TOKEN=jj-server-alice-auth-token"),
        "secret name must not be written as the bearer token literal:\n{iap_script}"
    );
    assert!(!iap_script.contains("JJ_SERVER_ALLOW_UNAUTHENTICATED"));
    assert!(
        iap_script.contains(
            "docker-credential-gcr configure-docker --registries=us-central1-docker.pkg.dev\n"
        ),
        "expected Artifact Registry docker-credential-gcr auth:\n{iap_script}"
    );
    assert!(
        iap_script.contains(&format!("docker pull '{pinned_img}'\n")),
        "expected pinned image pull:\n{iap_script}"
    );
    assert!(
        iap_script.contains("docker rm -f jj-server >/dev/null 2>&1 || true\n"),
        "expected idempotent container removal:\n{iap_script}"
    );
    assert!(
        iap_script.contains(&format!(
            "docker run -d --name jj-server --restart=always -p 8080:8080 --env-file /run/jj-server/env '{pinned_img}'\n"
        )),
        "expected docker run with --env-file:\n{iap_script}"
    );
    assert!(
        !iap_script.contains("docker run -d -e")
            && !iap_script.contains(" -e JJ_SERVER_AUTH_TOKEN"),
        "secrets must never be passed on docker run -e argv:\n{iap_script}"
    );

    // Public IP mode: omits --no-address, still uses COS + startup-script, and resolves natIP.
    fs::remove_file(&calls_log).unwrap();
    fs::remove_file(&script_capture).unwrap();
    fs::remove_file(&script_mode_capture).unwrap();
    let pub_ip = deploy_gce_vm(
        &fake_gcloud,
        "proj-a",
        "us-central1",
        "us-central1-a",
        "jj-server-alice-us-central1",
        "jj-server-alice-server",
        pinned_img,
        "jj-server-sa@proj-a.iam.gserviceaccount.com",
        "projects/proj-a/instances/jj-server-dev/databases/jj-server-alice",
        "gs://proj-a-jj-blobs-alice-us-central1",
        None,
        true,
        "jj-server-alice-auth-token",
    )
    .unwrap();
    assert_eq!(pub_ip, "203.0.113.99");

    let pub_calls = fs::read_to_string(&calls_log).unwrap();
    let pub_script = fs::read_to_string(&script_capture).unwrap();
    assert!(
        !pub_calls.contains("subnets update"),
        "public IP mode must not alter subnet private Google access:\n{pub_calls}"
    );
    assert!(
        !pub_calls.contains("--no-address"),
        "public IP mode must not pass --no-address:\n{pub_calls}"
    );
    assert!(
        !pub_calls.contains("create-with-container")
            && pub_calls.contains("--image-family=cos-stable")
            && pub_calls.contains("--metadata-from-file=startup-script="),
        "expected COS + startup-script in public IP mode:\n{pub_calls}"
    );
    assert!(
        !pub_calls.contains("JJ_SERVER_ALLOW_UNAUTHENTICATED"),
        "public IP mode must never enable unauthenticated mode:\n{pub_calls}"
    );
    assert!(pub_script.contains("printf 'JJ_SERVER_AUTH_TOKEN=%s\\n' \"$AUTH_TOKEN\"\n"));
    assert_eq!(
        fs::read_to_string(&script_mode_capture).unwrap().trim(),
        "600"
    );

    // Non-Google registry overrides omit `docker-credential-gcr`.
    let custom_script = render_gce_startup_script(
        "proj-a",
        "jj-server-alice-auth-token",
        "ghcr.io/example/jj-server:v1.0.0",
        "projects/p/instances/i/databases/d",
        "gs://bucket",
        None,
    )
    .unwrap();
    assert!(!custom_script.contains("docker-credential-gcr"));
    assert!(custom_script.contains("cat <<'__JJ_SERVER_ENV_EOF__'\n"));

    // Leading-dot hosts like `.pkg.dev` must not be treated as valid Artifact Registry hosts.
    let leading_dot_script = render_gce_startup_script(
        "proj-a",
        "jj-server-alice-auth-token",
        ".pkg.dev/proj/img:v1",
        "projects/p/instances/i/databases/d",
        "gs://bucket",
        None,
    )
    .unwrap();
    assert!(!leading_dot_script.contains("docker-credential-gcr"));
}

#[test]
fn required_gcp_apis_enables_secret_manager_for_gce() {
    let gce_apis = required_gcp_apis(GcpMode::Gce);
    assert!(gce_apis.contains(&"compute.googleapis.com"));
    assert!(gce_apis.contains(&"iap.googleapis.com"));
    assert!(gce_apis.contains(&"secretmanager.googleapis.com"));

    assert!(!required_gcp_apis(GcpMode::CloudRun).contains(&"secretmanager.googleapis.com"));
    assert!(!required_gcp_apis(GcpMode::Gke).contains(&"secretmanager.googleapis.com"));
}

#[cfg(unix)]
#[test]
fn ensure_gce_auth_secret_is_idempotent_pipes_stdin_and_grants_secret_accessor() {
    let _proc_guard = crate::lock_test_proc();
    let tmp = tempfile::tempdir().unwrap();
    let calls_log = tmp.path().join("gcloud-calls.log");
    let stdin_log = tmp.path().join("secret-stdin.txt");
    let fake_gcloud = tmp.path().join("fake-gcloud.sh");
    write_executable(
        &fake_gcloud,
        &format!(
            r#"#!/bin/sh
echo "$*" >> "{calls}"
case "$*" in
  "secrets describe "*)
    echo "ERROR: (gcloud.secrets.describe) NOT_FOUND: Secret not found." >&2
    exit 1
    ;;
  "secrets versions add "*)
    cat > "{stdin}"
    exit 0
    ;;
esac
exit 0
"#,
            calls = calls_log.display(),
            stdin = stdin_log.display(),
        ),
    );

    // Blank, multiline, or NUL tokens fail closed before calling gcloud.
    for bad_token in [
        "   ",
        "tok\nJJ_SERVER_ALLOW_UNAUTHENTICATED=true",
        "tok\rBAD=1",
        "tok\0bad",
    ] {
        assert!(
            ensure_gce_auth_secret(
                &fake_gcloud,
                "proj-a",
                "jj-server-alice-auth-token",
                "jj-server-sa@proj-a.iam.gserviceaccount.com",
                bad_token,
            )
            .is_err(),
            "expected bad token {bad_token:?} to be rejected"
        );
    }
    assert!(!calls_log.exists());

    // First deploy (secret absent): creates secret, adds version via stdin, binds secretAccessor.
    ensure_gce_auth_secret(
        &fake_gcloud,
        "proj-a",
        "jj-server-alice-auth-token",
        "jj-server-sa@proj-a.iam.gserviceaccount.com",
        "tok-secret-value-1",
    )
    .unwrap();

    let calls = fs::read_to_string(&calls_log).unwrap();
    assert!(
        calls.contains(
            "secrets create jj-server-alice-auth-token --replication-policy=automatic --project=proj-a"
        ),
        "expected secret create:\n{calls}"
    );
    assert!(
        calls.contains(
            "secrets versions add jj-server-alice-auth-token --project=proj-a --data-file=-"
        ),
        "expected secret version add via stdin:\n{calls}"
    );
    assert!(
        calls.contains(
            "secrets add-iam-policy-binding jj-server-alice-auth-token --project=proj-a --member=serviceAccount:jj-server-sa@proj-a.iam.gserviceaccount.com --role=roles/secretmanager.secretAccessor"
        ),
        "expected per-secret secretAccessor IAM binding:\n{calls}"
    );
    assert!(
        !calls.contains("tok-secret-value-1"),
        "bearer token must never appear in gcloud argv:\n{calls}"
    );
    assert_eq!(
        fs::read_to_string(&stdin_log).unwrap(),
        "tok-secret-value-1"
    );

    // Redeploy (secret already exists): skips `secrets create`, still adds version and binding.
    fs::remove_file(&calls_log).unwrap();
    let fake_gcloud_exists = tmp.path().join("fake-gcloud-exists.sh");
    write_executable(
        &fake_gcloud_exists,
        &format!(
            r#"#!/bin/sh
echo "$*" >> "{calls}"
case "$*" in
  "secrets versions add "*)
    cat > "{stdin}"
    exit 0
    ;;
esac
exit 0
"#,
            calls = calls_log.display(),
            stdin = stdin_log.display(),
        ),
    );
    ensure_gce_auth_secret(
        &fake_gcloud_exists,
        "proj-a",
        "jj-server-alice-auth-token",
        "jj-server-sa@proj-a.iam.gserviceaccount.com",
        "tok-secret-value-2",
    )
    .unwrap();

    let exists_calls = fs::read_to_string(&calls_log).unwrap();
    assert!(
        !exists_calls.contains("secrets create"),
        "idempotent create must skip `secrets create` when secret exists:\n{exists_calls}"
    );
    assert!(exists_calls.contains("secrets versions add jj-server-alice-auth-token"));
    assert!(exists_calls.contains("secrets add-iam-policy-binding jj-server-alice-auth-token"));
    assert_eq!(
        fs::read_to_string(&stdin_log).unwrap(),
        "tok-secret-value-2"
    );
}

#[cfg(unix)]
#[test]
fn down_gce_deletes_secret_manager_auth_secret_without_purge() {
    let _proc_guard = crate::lock_test_proc();
    let tmp = tempfile::tempdir().unwrap();
    let calls_log = tmp.path().join("calls.log");
    let fake_gcloud = tmp.path().join("fake-gcloud.sh");
    let fake_kubectl = tmp.path().join("fake-kubectl.sh");
    write_executable(
        &fake_gcloud,
        &format!(
            "#!/bin/sh\necho \"gcloud $*\" >> \"{}\"\nexit 0\n",
            calls_log.display()
        ),
    );
    write_executable(&fake_kubectl, "#!/bin/sh\nexit 0\n");

    let mut st = EnvState::new(
        "alice",
        "gce",
        "gcloud",
        "http://127.0.0.1:8080",
        None,
        AuthMode::None,
    );
    st.project_id = Some("example-proj".to_string());
    st.auth_token = Some("tok-gce".to_string());
    st.resources.gce_instances = vec!["us-central1-a/jj-server-alice-us-central1".to_string()];
    st.resources.gce_firewall_rule = Some("jj-server-alice-allow-grpc".to_string());
    st.resources.gce_auth_secret = Some("jj-server-alice-auth-token".to_string());
    save_state(tmp.path(), &st).unwrap();

    down_gcp_resources(
        &fake_gcloud,
        || Ok(fake_kubectl.clone()),
        tmp.path(),
        &mut st,
        false,
        Vec::new(),
    )
    .unwrap();

    let calls = fs::read_to_string(&calls_log).unwrap();
    assert!(
        calls.contains(
            "gcloud secrets delete jj-server-alice-auth-token --project=example-proj --quiet"
        ),
        "expected Secret Manager secret deletion on GCE teardown:\n{calls}"
    );
    assert!(st.resources.gce_auth_secret.is_none());
}

#[test]
fn env_image_tag_uris_are_env_scoped_unique_and_valid_oci_tags() {
    let uri_default = build_env_image_tag_uri(
        "us-central1",
        "proj-a",
        "jj-server",
        "default",
        "1764514400-deadbeef",
    );
    let uri_alice = build_env_image_tag_uri(
        "us-central1",
        "proj-a",
        "jj-server",
        "alice",
        "1764514400-deadbeef",
    );
    let uri_bob = build_env_image_tag_uri(
        "us-central1",
        "proj-a",
        "jj-server",
        "bob",
        "1764514400-deadbeef",
    );
    assert_eq!(
        uri_default,
        "us-central1-docker.pkg.dev/proj-a/jj-server/jj-server:default-1764514400-deadbeef"
    );
    assert_ne!(uri_default, uri_alice);
    assert_ne!(uri_alice, uri_bob);
    for uri in [&uri_default, &uri_alice, &uri_bob] {
        assert!(!uri.ends_with(":latest"), "must never use :latest: {uri}");
    }

    // Sanitization handles punctuation, slashes, and overly long inputs within OCI's 128-char cap.
    let long_env = format!("---{}/bad:env---", "a".repeat(80));
    let long_id = format!("..{}..", "b".repeat(120));
    let sanitized =
        build_env_image_tag_uri("europe-west1", "proj-a", "jj-server", &long_env, &long_id);
    let tag = sanitized.rsplit_once(':').unwrap().1;
    assert!(
        !tag.is_empty() && tag.len() <= 128,
        "invalid tag len: {tag}"
    );
    assert_ne!(tag, "latest");
    assert!(
        tag.bytes()
            .next()
            .is_some_and(|b| b.is_ascii_alphanumeric() || b == b'_'),
        "OCI tag must start with alphanumeric or underscore: {tag}"
    );
    assert!(
        tag.bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.' | b'-')),
        "OCI tag contains invalid characters: {tag}"
    );

    let fallback_env = build_env_image_tag_uri(
        "us-central1",
        "proj-a",
        "jj-server",
        "...",
        "1764514400-12345678",
    );
    assert!(
        fallback_env.ends_with("/jj-server:env-1764514400-12345678"),
        "unexpected fallback URI: {fallback_env}"
    );

    let id1 = generate_image_build_id();
    let id2 = generate_image_build_id();
    assert!(!id1.is_empty());
    assert_ne!(id1, id2);
}

#[test]
fn pin_image_uri_with_digest_strips_tag_preserves_port_and_validates_sha256() {
    let valid_digest = "sha256:0123456789ABCDEF0123456789abcdef0123456789abcdef0123456789abcdef";
    let expected_lower = "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";

    let tag_uri = "us-central1-docker.pkg.dev/proj-a/jj-server/jj-server:alice-1764514400-deadbeef";
    assert_eq!(
        pin_image_uri_with_digest(tag_uri, &format!("  {valid_digest}\n")).as_deref(),
        Some(
            format!("us-central1-docker.pkg.dev/proj-a/jj-server/jj-server@{expected_lower}")
                .as_str()
        )
    );

    // Registry port before the first slash is preserved while stripping the `:tag`.
    assert_eq!(
        pin_image_uri_with_digest("localhost:5000/repo/jj-server:alice-1", valid_digest).as_deref(),
        Some(format!("localhost:5000/repo/jj-server@{expected_lower}").as_str())
    );

    // Reject empty or tag-only image URIs that would produce a bare `@sha256:...` reference.
    for empty_base in ["", "   ", ":tag", "@sha256:old"] {
        assert_eq!(
            pin_image_uri_with_digest(empty_base, valid_digest),
            None,
            "expected empty image base {empty_base:?} to be rejected"
        );
    }

    // Reject malformed, truncated, or non-sha256 digests.
    for bad in [
        "",
        "   ",
        "sha256:abcd",
        "sha256:zzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzz",
        "md5:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
    ] {
        assert_eq!(
            pin_image_uri_with_digest(tag_uri, bad),
            None,
            "expected malformed digest {bad:?} to be rejected"
        );
    }
}

#[cfg(unix)]
#[test]
fn resolve_pinned_image_uri_pins_digest_and_falls_back_to_env_tag() {
    let _proc_guard = crate::lock_test_proc();
    let tmp = tempfile::tempdir().unwrap();
    let calls_log = tmp.path().join("describe-calls.log");
    let tag_uri = "us-central1-docker.pkg.dev/proj-a/jj-server/jj-server:alice-1764514400-deadbeef";
    let digest = "sha256:abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789";

    let fake_ok = tmp.path().join("gcloud-ok.sh");
    write_executable(
        &fake_ok,
        &format!(
            "#!/bin/sh\necho \"$*\" >> \"{}\"\necho \"{digest}\"\nexit 0\n",
            calls_log.display()
        ),
    );
    let pinned = resolve_pinned_image_uri(&fake_ok, "proj-a", tag_uri);
    assert_eq!(
        pinned,
        format!("us-central1-docker.pkg.dev/proj-a/jj-server/jj-server@{digest}")
    );
    let calls = fs::read_to_string(&calls_log).unwrap();
    assert!(
        calls.contains(&format!(
            "artifacts docker images describe {tag_uri} --project=proj-a --format=value(image_summary.digest)"
        )),
        "unexpected describe args:\n{calls}"
    );

    // Failed lookup falls back to the unique env-scoped tag rather than `:latest`.
    let fake_err = tmp.path().join("gcloud-err.sh");
    write_executable(
        &fake_err,
        "#!/bin/sh\necho 'permission denied' >&2\nexit 1\n",
    );
    assert_eq!(
        resolve_pinned_image_uri(&fake_err, "proj-a", tag_uri),
        tag_uri
    );

    // Unexpected stdout format also falls back cleanly to the env-scoped tag.
    let fake_bad = tmp.path().join("gcloud-bad.sh");
    write_executable(&fake_bad, "#!/bin/sh\necho 'not-a-digest'\nexit 0\n");
    assert_eq!(
        resolve_pinned_image_uri(&fake_bad, "proj-a", tag_uri),
        tag_uri
    );
}

#[cfg(unix)]
#[test]
fn submit_cloud_build_image_uses_buildkit_config_and_image_substitution() {
    let _proc_guard = crate::lock_test_proc();
    let repo_root = workspace_root();
    let config_file = repo_root.join(CLOUD_BUILD_CONFIG);
    assert!(
        config_file.is_file(),
        "expected Cloud Build config at {}",
        config_file.display()
    );
    let config_body = fs::read_to_string(&config_file).unwrap();
    assert!(
        config_body.contains("DOCKER_BUILDKIT=1"),
        "Cloud Build config must enable DOCKER_BUILDKIT=1:\n{config_body}"
    );
    assert!(
        config_body.contains("$_IMAGE") && config_body.contains("images:"),
        "Cloud Build config must build and push $_IMAGE:\n{config_body}"
    );

    let tmp = tempfile::tempdir().unwrap();
    let calls_log = tmp.path().join("builds-submit.log");
    let fake_gcloud = tmp.path().join("gcloud.sh");
    write_executable(
        &fake_gcloud,
        &format!(
            "#!/bin/sh\necho \"$*\" >> \"{}\"\nexit 0\n",
            calls_log.display()
        ),
    );
    let tag_uri = "us-central1-docker.pkg.dev/proj-a/jj-server/jj-server:alice-1764514400-deadbeef";
    submit_cloud_build_image(&fake_gcloud, &repo_root, "proj-a", tag_uri).unwrap();

    let calls = fs::read_to_string(&calls_log).unwrap();
    assert_eq!(
        calls.trim(),
        format!(
            "builds submit --project=proj-a --config={CLOUD_BUILD_CONFIG} --substitutions=_IMAGE={tag_uri} ."
        )
    );
    assert!(
        !calls.contains("--tag="),
        "must use --config instead of --tag so BuildKit is enabled:\n{calls}"
    );

    // Fails fast before invoking gcloud if the config file is absent.
    let err = submit_cloud_build_image(&fake_gcloud, tmp.path(), "proj-a", tag_uri).unwrap_err();
    assert!(err.to_string().contains("Cloud Build config missing"));
}

#[cfg(unix)]
#[test]
fn spawn_iap_tunnel_retries_early_exit_until_listening_and_bounds_failures() {
    let _proc_guard = crate::lock_test_proc();
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let tmp = tempfile::tempdir().unwrap();
        let attempt_file = tmp.path().join("attempt.txt");
        let ready_file = tmp.path().join("ready.txt");
        let fake_gcloud = tmp.path().join("fake-gcloud-iap.sh");
        write_executable(
            &fake_gcloud,
            &format!(
                r#"#!/bin/sh
n=0
if [ -f "{attempt}" ]; then
  n=$(cat "{attempt}")
fi
n=$((n + 1))
echo "$n" > "{attempt}"
if [ "$n" -eq 1 ]; then
  echo "ERROR: (gcloud.compute.start-iap-tunnel) Error while connecting [4047: 'Failed to lookup instance']." >&2
  exit 1
fi
: > "{ready}"
exec sleep 30
"#,
                attempt = attempt_file.display(),
                ready = ready_file.display(),
            ),
        );

        let free_port = std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        let ready_watch = ready_file.clone();
        let listener_task = tokio::spawn(async move {
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
            while !ready_watch.exists() && std::time::Instant::now() < deadline {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
            let listener = tokio::net::TcpListener::bind(("127.0.0.1", free_port))
                .await
                .unwrap();
            let _ = listener.accept().await;
        });

        let (proc, mut watched) = spawn_iap_tunnel_with_retry(
            &fake_gcloud,
            tmp.path(),
            "proj-a",
            "us-central1-a",
            "jj-server-alice-us-central1",
            free_port,
            IapTunnelRetry {
                timeout: std::time::Duration::from_secs(5),
                poll_interval: std::time::Duration::from_millis(20),
                retry_delay: std::time::Duration::from_millis(30),
            },
        )
        .await
        .unwrap();

        assert_eq!(proc.pid, watched.child.id());
        assert_eq!(fs::read_to_string(&attempt_file).unwrap().trim(), "2");
        let log = fs::read_to_string(&watched.log_path).unwrap();
        assert!(
            log.contains("4047: 'Failed to lookup instance'"),
            "expected first attempt error in tunnel log:\n{log}"
        );
        let _ = watched.child.kill();
        let _ = watched.child.wait();
        listener_task.await.unwrap();

        // Persistent early exits give up once the retry budget expires.
        let always_fail = tmp.path().join("fake-gcloud-fail.sh");
        write_executable(&always_fail, "#!/bin/sh\necho '4047' >&2\nexit 1\n");
        let fail_port = std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        let err = match spawn_iap_tunnel_with_retry(
            &always_fail,
            tmp.path(),
            "proj-a",
            "us-central1-a",
            "jj-server-alice-us-central1",
            fail_port,
            IapTunnelRetry {
                timeout: std::time::Duration::from_millis(150),
                poll_interval: std::time::Duration::from_millis(15),
                retry_delay: std::time::Duration::from_millis(25),
            },
        )
        .await
        {
            Ok((_, mut child)) => {
                let _ = child.child.kill();
                let _ = child.child.wait();
                panic!("expected persistent tunnel failures to return Err");
            }
            Err(err) => err,
        };
        let msg = err.to_string();
        assert!(
            msg.contains("exited during startup") && msg.contains("attempt(s)"),
            "unexpected error: {msg}"
        );
    });
}
