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

//! Google Cloud compute topology deployment (Cloud Run, GCE, and GKE) for `cargo xtask up`.
//!
//! # Authority and Crash-Safety Ordering
//! Pre-validates options, verifies storage ownership preservation, and checks loopback tunnel
//! ports before mutating state or creating compute resources. Each compute resource is persisted
//! into `.jj-server/<env>.json` before its creation command runs.
//!
//! # Cross-Process and RPC Boundaries
//! GKE serves behind a `ClusterIP` service reached via loopback `kubectl port-forward`, and GCE
//! defaults to private IAP TCP tunnels on Container-Optimized OS VMs whose startup script fetches
//! the bearer token from Secret Manager at boot and writes a `0600` env file for
//! `docker run --env-file` (never embedding the token in instance metadata). Both register
//! [`WatchedChild`] handles so health polling fails fast if a tunnel exits early.

use std::ffi::OsString;
use std::fs;
use std::io::Write;
use std::net::{Ipv4Addr, SocketAddr};
use std::path::Path;
use std::process::Command;
use std::time::{Duration, Instant};

use super::infra::{
    SharedGcpInfra, apply_gke_auth_secret, ensure_absent, ensure_cloud_run_service_absent,
    ensure_gce_auth_secret, ensure_gce_vm_absent, ensure_gke_workload_absent,
    gcloud_resource_exists, locate_kubectl, parse_gce_nat_ip, provision_shared_infra, run_gcloud,
    select_gce_zone,
};
use super::{
    GKE_AUTH_SECRET_NAME, GKE_NAMESPACE, GKE_PORT_FORWARD_MARKER, GcpDeployOptions, GcpMode,
    GcpTools, blob_bucket_name, carry_forward_gcp_ownership, ensure_gcp_ownership_preserved,
    env_resource_name, generate_auth_token, gke_kube_context, validate_gcp_options,
};
use crate::local::{
    WatchedChild, ensure_loopback_port_free, spawn_bg_child, wait_until_healthy_with_children,
};
use crate::state::{AuthMode, BoxError, EnvState, ManagedProcess, ensure_private_dir, save_state};

pub async fn up_gcp(
    root: &Path,
    env_name: &str,
    mode: GcpMode,
    opts: &GcpDeployOptions,
    tools: &GcpTools,
    previous_state: Option<&EnvState>,
) -> Result<EnvState, BoxError> {
    validate_gcp_options(env_name, mode, opts)?;
    if let Some(prev) = previous_state {
        ensure_gcp_ownership_preserved(prev, env_name, mode, opts)?;
    }

    let primary_local_port = if opts.peer_region.is_some() && opts.local_port == 8080 {
        8081
    } else {
        opts.local_port
    };
    if mode == GcpMode::Gce && !opts.gce_public_ip {
        ensure_loopback_port_free(primary_local_port)?;
        if opts.peer_region.is_some() {
            ensure_loopback_port_free(opts.local_peer_port)?;
        }
    }
    if mode == GcpMode::Gke {
        ensure_loopback_port_free(opts.local_port)?;
    }

    if opts.gce_public_ip {
        eprintln!(
            "warning: `--gce-public-ip` serves plaintext HTTP/2 without TLS; the bearer token travels unencrypted over the network. Use the default IAP tunnel or put a TLS load balancer in front of GCE on untrusted networks."
        );
    }

    let primary_bucket = blob_bucket_name(&opts.project_id, env_name, &opts.region)?;
    let peer_bucket = match &opts.peer_region {
        Some(peer_reg) => Some(blob_bucket_name(&opts.project_id, env_name, peer_reg)?),
        None => None,
    };
    let gcloud = tools.gcloud.clone();
    let kubectl = if mode == GcpMode::Gke {
        match &tools.kubectl {
            Some(path) => Some(path.clone()),
            None => Some(locate_kubectl()?),
        }
    } else {
        None
    };
    let auth = match mode {
        GcpMode::CloudRun => AuthMode::GcloudIdentityToken,
        GcpMode::Gce | GcpMode::Gke => AuthMode::None,
    };

    let mut state = EnvState::new(env_name, mode.as_str(), "gcloud", "pending", None, auth);
    state.project_id = Some(opts.project_id.clone());
    carry_forward_gcp_ownership(
        previous_state,
        &mut state,
        opts,
        &primary_bucket,
        peer_bucket.as_deref(),
        mode,
    );
    save_state(root, &state)?;

    let proj_flag = format!("--project={}", opts.project_id);
    let SharedGcpInfra {
        sa_email,
        image_uri,
    } = provision_shared_infra(
        &gcloud,
        root,
        mode,
        opts,
        &primary_bucket,
        peer_bucket.as_deref(),
        &mut state,
    )?;

    let spanner_db_uri = format!(
        "projects/{}/instances/{}/databases/{}",
        opts.project_id, opts.spanner_instance, opts.spanner_database
    );
    let primary_gcs_uri = format!("gs://{primary_bucket}");
    let peer_gcs_uri = peer_bucket.as_ref().map(|b| format!("gs://{b}"));

    let mut watched_children: Vec<WatchedChild> = Vec::new();
    match mode {
        GcpMode::CloudRun => {
            let service = env_resource_name("jj-server", env_name);
            ensure_cloud_run_service_absent(&gcloud, &opts.project_id, &opts.region, &service)?;
            state
                .resources
                .cloud_run_services
                .push(format!("{}/{service}", opts.region));
            save_state(root, &state)?;
            let url_primary = deploy_cloud_run_region(
                &gcloud,
                &opts.project_id,
                &opts.region,
                &service,
                &image_uri,
                &sa_email,
                &spanner_db_uri,
                &primary_gcs_uri,
                peer_gcs_uri.as_deref(),
            )?;
            state.endpoints.primary = url_primary;

            if let (Some(peer_reg), Some(peer_gcs)) = (&opts.peer_region, &peer_gcs_uri) {
                ensure_cloud_run_service_absent(&gcloud, &opts.project_id, peer_reg, &service)?;
                state
                    .resources
                    .cloud_run_services
                    .push(format!("{peer_reg}/{service}"));
                save_state(root, &state)?;
                let url_peer = deploy_cloud_run_region(
                    &gcloud,
                    &opts.project_id,
                    peer_reg,
                    &service,
                    &image_uri,
                    &sa_email,
                    &spanner_db_uri,
                    peer_gcs,
                    Some(&primary_gcs_uri),
                )?;
                state.endpoints.peer = Some(url_peer);
            }
            save_state(root, &state)?;
        }
        GcpMode::Gce => {
            let fw_name = format!("jj-server-{env_name}-allow-grpc");
            let vm_tag = format!("jj-server-{env_name}-server");
            ensure_absent(
                &gcloud,
                &[
                    "compute",
                    "firewall-rules",
                    "describe",
                    &fw_name,
                    &proj_flag,
                ],
                &format!("firewall rule {fw_name}"),
                &format!("gcloud compute firewall-rules delete {fw_name} {proj_flag}"),
            )?;
            // The server port is open only to IAP's TCP forwarding range or to the ranges
            // passed with `--allow-cidr`, and only on this environment's VMs; xtask never
            // creates a rule without source ranges, which gcloud would open to 0.0.0.0/0.
            let source_ranges = if opts.gce_public_ip {
                opts.allow_cidrs.join(",")
            } else {
                "35.235.240.0/20".to_string()
            };
            if source_ranges.is_empty() {
                return Err("refusing to create a firewall rule without source ranges".into());
            }
            state.resources.gce_firewall_rule = Some(fw_name.clone());
            save_state(root, &state)?;
            run_gcloud(
                &gcloud,
                [
                    "compute",
                    "firewall-rules",
                    "create",
                    &fw_name,
                    &proj_flag,
                    "--allow=tcp:8080",
                    &format!("--target-tags={vm_tag}"),
                    &format!("--source-ranges={source_ranges}"),
                ],
            )?;
            // Always require bearer auth on GCE VMs, including private IAP-tunneled VMs, because
            // the `default` VPC's `default-allow-internal` rule allows VPC-internal traffic to
            // port 8080. Store the token in Secret Manager (never in GCE instance metadata) and
            // grant only this secret's `secretAccessor` role to the VM service account.
            let gce_auth_token = generate_auth_token();
            let gce_auth_secret = format!("jj-server-{env_name}-auth-token");
            state.auth_token = Some(gce_auth_token.clone());
            state.resources.gce_auth_secret = Some(gce_auth_secret.clone());
            save_state(root, &state)?;
            ensure_gce_auth_secret(
                &gcloud,
                &opts.project_id,
                &gce_auth_secret,
                &sa_email,
                &gce_auth_token,
            )?;

            let zone_primary = select_gce_zone(&gcloud, &opts.project_id, &opts.region)?;
            let vm_primary = format!("jj-server-{env_name}-{}", opts.region);
            ensure_gce_vm_absent(&gcloud, &opts.project_id, &zone_primary, &vm_primary)?;
            state
                .resources
                .gce_instances
                .push(format!("{zone_primary}/{vm_primary}"));
            save_state(root, &state)?;
            let ip_primary = deploy_gce_vm(
                &gcloud,
                &opts.project_id,
                &opts.region,
                &zone_primary,
                &vm_primary,
                &vm_tag,
                &image_uri,
                &sa_email,
                &spanner_db_uri,
                &primary_gcs_uri,
                peer_gcs_uri.as_deref(),
                opts.gce_public_ip,
                &gce_auth_secret,
            )?;
            if opts.gce_public_ip {
                state.endpoints.primary = format!("http://{ip_primary}:8080");
            } else {
                let (tunnel, watched) = spawn_iap_tunnel(
                    &gcloud,
                    root,
                    &opts.project_id,
                    &zone_primary,
                    &vm_primary,
                    primary_local_port,
                )
                .await?;
                state.resources.processes.push(tunnel);
                watched_children.push(watched);
                state.endpoints.primary = format!("http://127.0.0.1:{primary_local_port}");
            }
            save_state(root, &state)?;

            if let (Some(peer_reg), Some(peer_gcs)) = (&opts.peer_region, &peer_gcs_uri) {
                let zone_peer = select_gce_zone(&gcloud, &opts.project_id, peer_reg)?;
                let vm_peer = format!("jj-server-{env_name}-{peer_reg}");
                ensure_gce_vm_absent(&gcloud, &opts.project_id, &zone_peer, &vm_peer)?;
                state
                    .resources
                    .gce_instances
                    .push(format!("{zone_peer}/{vm_peer}"));
                save_state(root, &state)?;
                let ip_peer = deploy_gce_vm(
                    &gcloud,
                    &opts.project_id,
                    peer_reg,
                    &zone_peer,
                    &vm_peer,
                    &vm_tag,
                    &image_uri,
                    &sa_email,
                    &spanner_db_uri,
                    peer_gcs,
                    Some(&primary_gcs_uri),
                    opts.gce_public_ip,
                    &gce_auth_secret,
                )?;
                if opts.gce_public_ip {
                    state.endpoints.peer = Some(format!("http://{ip_peer}:8080"));
                } else {
                    let (tunnel, watched) = spawn_iap_tunnel(
                        &gcloud,
                        root,
                        &opts.project_id,
                        &zone_peer,
                        &vm_peer,
                        opts.local_peer_port,
                    )
                    .await?;
                    state.resources.processes.push(tunnel);
                    watched_children.push(watched);
                    state.endpoints.peer =
                        Some(format!("http://127.0.0.1:{}", opts.local_peer_port));
                }
                save_state(root, &state)?;
            }
        }
        GcpMode::Gke => {
            let cluster_exists = gcloud_resource_exists(
                &gcloud,
                &[
                    "container",
                    "clusters",
                    "describe",
                    &opts.gke_cluster,
                    &format!("--region={}", opts.region),
                    &proj_flag,
                ],
            )?;
            state.resources.gke_cluster = Some(opts.gke_cluster.clone());
            state.resources.gke_region = Some(opts.region.clone());
            if !cluster_exists {
                state.resources.gke_cluster_created = true;
            }
            save_state(root, &state)?;
            if !cluster_exists {
                println!(
                    "==> Creating GKE Autopilot cluster {} in {}...",
                    opts.gke_cluster, opts.region
                );
                run_gcloud(
                    &gcloud,
                    [
                        "container",
                        "clusters",
                        "create-auto",
                        &opts.gke_cluster,
                        &format!("--region={}", opts.region),
                        &proj_flag,
                    ],
                )?;
            }

            run_gcloud(
                &gcloud,
                [
                    "container",
                    "clusters",
                    "get-credentials",
                    &opts.gke_cluster,
                    &format!("--region={}", opts.region),
                    &proj_flag,
                ],
            )?;
            // Pin every kubectl call (here and in `down`) to this cluster: the current context
            // can change at any time, for example when `up k8s` creates a kind cluster.
            let kube_context = gke_kube_context(&opts.project_id, &opts.region, &opts.gke_cluster);
            let kubectl = kubectl.as_deref().unwrap_or_else(|| Path::new("kubectl"));
            if cluster_exists {
                ensure_gke_workload_absent(kubectl, &kube_context)?;
            }
            state.resources.kube_context = Some(kube_context.clone());
            save_state(root, &state)?;
            run_gcloud(
                &gcloud,
                [
                    "iam",
                    "service-accounts",
                    "add-iam-policy-binding",
                    &sa_email,
                    &proj_flag,
                    "--role=roles/iam.workloadIdentityUser",
                    &format!(
                        "--member=serviceAccount:{}.svc.id.goog[default/jj-server-ksa]",
                        opts.project_id
                    ),
                ],
            )?;

            // GKE manifest fails closed via `JJ_SERVER_AUTH_TOKEN_FILE: /etc/jj-server/auth/tokens`
            // backed by Secret `jj-server-auth`. Generate and persist the token before applying.
            let token = generate_auth_token();
            state.auth_token = Some(token.clone());
            state.resources.gke_auth_secret = Some(GKE_AUTH_SECRET_NAME.to_string());
            save_state(root, &state)?;
            apply_gke_auth_secret(kubectl, &kube_context, GKE_AUTH_SECRET_NAME, &token)?;

            let template = fs::read_to_string(root.join("deploy/k8s/gcp/gke.yaml"))?;
            let rendered = template
                .replace("__GCP_SERVICE_ACCOUNT__", &sa_email)
                .replace("__IMAGE_URI__", &image_uri)
                .replace("__SPANNER_DATABASE__", &spanner_db_uri)
                .replace("__GCS_BUCKET__", &primary_gcs_uri)
                .replace(
                    "__GCS_PEER_BUCKETS__",
                    peer_gcs_uri.as_deref().unwrap_or(""),
                );
            let state_dir = root.join(".jj-server");
            ensure_private_dir(&state_dir)?;
            let rendered_path = state_dir.join(format!("gke-rendered-{env_name}.yaml"));
            fs::write(&rendered_path, rendered)?;
            state.resources.kube_manifest = Some(rendered_path.display().to_string());
            save_state(root, &state)?;

            let status = Command::new(kubectl)
                .args([
                    "--context",
                    &kube_context,
                    "--namespace",
                    GKE_NAMESPACE,
                    "apply",
                    "-f",
                ])
                .arg(&rendered_path)
                .status()?;
            if !status.success() {
                return Err("`kubectl apply` to GKE failed".into());
            }
            let status = Command::new(kubectl)
                .args([
                    "--context",
                    &kube_context,
                    "--namespace",
                    GKE_NAMESPACE,
                    "rollout",
                    "status",
                    "deployment/jj-server",
                    "--timeout=10m",
                ])
                .status()?;
            if !status.success() {
                return Err("GKE deployment jj-server did not become ready".into());
            }

            // The Service is ClusterIP-only, so the server is never on a public IP. Reach it
            // through a local `kubectl port-forward`, managed like the GCE IAP tunnel.
            ensure_loopback_port_free(opts.local_port)?;
            println!(
                "==> Starting kubectl port-forward 127.0.0.1:{} -> service/jj-server:8080...",
                opts.local_port
            );
            let pf_log = state_dir.join(format!("{env_name}-port-forward.log"));
            let port_spec = format!("{}:8080", opts.local_port);
            let pf_child = spawn_bg_child(
                kubectl,
                [
                    "--context",
                    &kube_context,
                    "--namespace",
                    GKE_NAMESPACE,
                    "port-forward",
                    "service/jj-server",
                    &port_spec,
                    "--address=127.0.0.1",
                ],
                &[],
                &pf_log,
            )?;
            state
                .resources
                .processes
                .push(ManagedProcess::new(pf_child.id(), GKE_PORT_FORWARD_MARKER));
            watched_children.push(WatchedChild::new(
                "kubectl port-forward (GKE)",
                pf_child,
                &pf_log,
            ));
            state.endpoints.primary = format!("http://127.0.0.1:{}", opts.local_port);
            save_state(root, &state)?;
        }
    }

    let token = state.auth_token.as_deref();
    wait_until_healthy_with_children(
        &state.endpoints.primary,
        state.auth,
        token,
        Duration::from_secs(90),
        &mut watched_children,
    )
    .await?;
    if let Some(peer) = &state.endpoints.peer {
        wait_until_healthy_with_children(
            peer,
            state.auth,
            token,
            Duration::from_secs(90),
            &mut watched_children,
        )
        .await?;
    }
    Ok(state)
}

#[allow(clippy::too_many_arguments)]
fn deploy_cloud_run_region(
    gcloud: &Path,
    project_id: &str,
    region: &str,
    service: &str,
    image_uri: &str,
    sa_email: &str,
    spanner_db_uri: &str,
    gcs_uri: &str,
    peer_gcs_uri: Option<&str>,
) -> Result<String, BoxError> {
    println!("==> Deploying Cloud Run service {service} in {region}...");
    let peer_str = peer_gcs_uri.unwrap_or("");
    let env_arg = format!(
        "--set-env-vars=^@^JJ_SERVER_ALLOW_UNAUTHENTICATED=true@STORE_TYPE=spanner@SPANNER_DATABASE={spanner_db_uri}@BLOB_STORE=gcs@GCS_BUCKET={gcs_uri}@GCS_PEER_BUCKETS={peer_str}"
    );
    let proj_flag = format!("--project={project_id}");
    let reg_flag = format!("--region={region}");
    run_gcloud(
        gcloud,
        [
            "run",
            "deploy",
            service,
            &proj_flag,
            &reg_flag,
            &format!("--image={image_uri}"),
            &format!("--service-account={sa_email}"),
            "--no-allow-unauthenticated",
            "--use-http2",
            &env_arg,
        ],
    )?;
    run_gcloud(
        gcloud,
        [
            "run",
            "services",
            "describe",
            service,
            &proj_flag,
            &reg_flag,
            "--format=value(status.url)",
        ],
    )
}

fn shell_single_quote(value: &str) -> String {
    format!("'{}'", value.replace('\'', "'\"'\"'"))
}

/// Extracts the registry host from an Artifact Registry (`*.pkg.dev`) or Container Registry
/// (`gcr.io` / `*.gcr.io`) image URI so `docker-credential-gcr` configures Docker auth for it.
fn extract_google_registry_host(image_uri: &str) -> Option<&str> {
    let (host, _) = image_uri.split_once('/')?;
    let valid_host = !host.is_empty()
        && !host.starts_with('.')
        && host
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-'));
    if valid_host && (host.ends_with(".pkg.dev") || host == "gcr.io" || host.ends_with(".gcr.io")) {
        Some(host)
    } else {
        None
    }
}

/// Renders a Container-Optimized OS startup script that fetches the bearer auth token from
/// Secret Manager at boot (using the VM metadata server's OAuth2 token via `curl -K -` so neither
/// token appears in instance metadata, logs, or process arguments), fails closed if the fetch or
/// decode fails, writes a `0600` `/run/jj-server/env` file, configures Artifact Registry Docker auth
/// when needed, pulls the pinned image, and starts `jj-server`.
pub(super) fn render_gce_startup_script(
    project_id: &str,
    auth_secret_name: &str,
    image_uri: &str,
    spanner_db_uri: &str,
    gcs_uri: &str,
    peer_gcs_uri: Option<&str>,
) -> Result<String, BoxError> {
    if project_id.is_empty()
        || !project_id
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
    {
        return Err(format!("invalid GCP project ID for GCE VM: {project_id:?}").into());
    }
    if auth_secret_name.is_empty()
        || !auth_secret_name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
    {
        return Err(
            format!("invalid Secret Manager secret name for GCE VM: {auth_secret_name:?}").into(),
        );
    }
    if image_uri.trim().is_empty()
        || image_uri.starts_with('-')
        || image_uri
            .bytes()
            .any(|b| !b.is_ascii_graphic() || matches!(b, b'"' | b'\'' | b'\\'))
    {
        return Err(format!("invalid container image URI for GCE VM: {image_uri:?}").into());
    }
    let peer_str = peer_gcs_uri.unwrap_or("");
    for (label, value) in [
        ("SPANNER_DATABASE", spanner_db_uri),
        ("GCS_BUCKET", gcs_uri),
        ("GCS_PEER_BUCKETS", peer_str),
    ] {
        if value.contains(['\n', '\r', '\0']) {
            return Err(format!(
                "invalid {label} value for GCE VM startup script: control characters are not allowed"
            )
            .into());
        }
    }

    let quoted_image = shell_single_quote(image_uri);
    let docker_auth_line = match extract_google_registry_host(image_uri) {
        Some(registry_host) => {
            format!("docker-credential-gcr configure-docker --registries={registry_host}\n")
        }
        None => String::new(),
    };
    let secret_access_url = format!(
        "https://secretmanager.googleapis.com/v1/projects/{project_id}/secrets/{auth_secret_name}/versions/latest:access"
    );

    // Every non-secret line inside the single-quoted heredoc begins with `KEY=`, so the `=`-free
    // delimiter cannot collide with any single-line value. The bearer token is fetched at boot
    // from Secret Manager using built-in COS tools (`curl`, `sed`, `base64`, bash builtin
    // `printf`) so it never appears in instance metadata, logs, or external process argv.
    Ok(format!(
        "#!/bin/bash\n\
         set -euo pipefail\n\
         \n\
         install -d -m 0700 /run/jj-server /run/jj-server/home /run/jj-server/home/.docker\n\
         export HOME=/run/jj-server/home\n\
         export DOCKER_CONFIG=/run/jj-server/home/.docker\n\
         \n\
         ACCESS_TOKEN=\"$(curl -fsS --retry 5 --retry-delay 2 --retry-connrefused \\\n\
           -H 'Metadata-Flavor: Google' \\\n\
           'http://metadata.google.internal/computeMetadata/v1/instance/service-accounts/default/token' \\\n\
           | tr -d '\\r\\n' \\\n\
           | sed -n 's/.*\"access_token\"[[:space:]]*:[[:space:]]*\"\\([^\"]*\\)\".*/\\1/p')\"\n\
         if [ -z \"$ACCESS_TOKEN\" ]; then\n\
           echo \"error: failed to obtain GCE metadata access token\" >&2\n\
           exit 1\n\
         fi\n\
         \n\
         SECRET_B64=\"\"\n\
         for attempt in 1 2 3 4 5; do\n\
           if SECRET_JSON=\"$(printf 'header = \"Authorization: Bearer %s\"\\n' \"$ACCESS_TOKEN\" \\\n\
             | curl -fsS --retry 3 --retry-delay 2 --retry-connrefused -K - \\\n\
               '{secret_access_url}')\"; then\n\
             SECRET_B64=\"$(printf '%s\\n' \"$SECRET_JSON\" \\\n\
               | tr -d '\\r\\n' \\\n\
               | sed -n 's/.*\"data\"[[:space:]]*:[[:space:]]*\"\\([^\"]*\\)\".*/\\1/p')\"\n\
             unset SECRET_JSON\n\
             if [ -n \"$SECRET_B64\" ]; then\n\
               break\n\
             fi\n\
           fi\n\
           if [ \"$attempt\" -lt 5 ]; then\n\
             sleep 5\n\
           fi\n\
         done\n\
         unset ACCESS_TOKEN\n\
         if [ -z \"$SECRET_B64\" ]; then\n\
           echo \"error: failed to fetch bearer auth token from Secret Manager\" >&2\n\
           exit 1\n\
         fi\n\
         \n\
         AUTH_TOKEN=\"$(printf '%s' \"$SECRET_B64\" | tr '_-' '/+' | base64 -d | tr -d '\\r\\n')\"\n\
         unset SECRET_B64\n\
         if [ -z \"$AUTH_TOKEN\" ]; then\n\
           echo \"error: decoded bearer auth token from Secret Manager is empty\" >&2\n\
           exit 1\n\
         fi\n\
         \n\
         (\n\
           umask 077\n\
           {{\n\
             cat <<'__JJ_SERVER_ENV_EOF__'\n\
         HOST=0.0.0.0\n\
         PORT=8080\n\
         STORE_TYPE=spanner\n\
         BLOB_STORE=gcs\n\
         SPANNER_DATABASE={spanner_db_uri}\n\
         GCS_BUCKET={gcs_uri}\n\
         GCS_PEER_BUCKETS={peer_str}\n\
         __JJ_SERVER_ENV_EOF__\n\
             printf 'JJ_SERVER_AUTH_TOKEN=%s\\n' \"$AUTH_TOKEN\"\n\
           }} > /run/jj-server/env.tmp\n\
           chmod 0600 /run/jj-server/env.tmp\n\
           mv -f /run/jj-server/env.tmp /run/jj-server/env\n\
         )\n\
         unset AUTH_TOKEN\n\
         \n\
         {docker_auth_line}\
         docker pull {quoted_image}\n\
         docker rm -f jj-server >/dev/null 2>&1 || true\n\
         docker run -d --name jj-server --restart=always -p 8080:8080 --env-file /run/jj-server/env {quoted_image}\n"
    ))
}

/// Creates a Container-Optimized OS VM running the server image via a startup script. The startup
/// script fetches the bearer auth token from Secret Manager at boot into a `0600` `/run/jj-server/env`
/// file passed to `docker run --env-file` so the token never appears in GCE instance metadata or
/// process arguments and VPC-internal traffic (`default-allow-internal`) cannot reach the server
/// unauthenticated. When `public_ip` is false, passes `--no-address` for IAP-only access.
#[allow(clippy::too_many_arguments)]
pub(super) fn deploy_gce_vm(
    gcloud: &Path,
    project_id: &str,
    region: &str,
    zone: &str,
    vm_name: &str,
    network_tag: &str,
    image_uri: &str,
    sa_email: &str,
    spanner_db_uri: &str,
    gcs_uri: &str,
    peer_gcs_uri: Option<&str>,
    public_ip: bool,
    auth_secret_name: &str,
) -> Result<String, BoxError> {
    let script_body = render_gce_startup_script(
        project_id,
        auth_secret_name,
        image_uri,
        spanner_db_uri,
        gcs_uri,
        peer_gcs_uri,
    )?;
    let proj_flag = format!("--project={project_id}");
    let zone_flag = format!("--zone={zone}");
    if !public_ip {
        let _ = run_gcloud(
            gcloud,
            [
                "compute",
                "networks",
                "subnets",
                "update",
                "default",
                &format!("--region={region}"),
                &proj_flag,
                "--enable-private-ip-google-access",
            ],
        );
    }
    println!("==> Launching GCE Container-Optimized OS VM {vm_name} in {zone}...");
    let sa_flag = format!("--service-account={sa_email}");
    let tags_flag = format!("--tags={network_tag}");
    let mut startup_script = tempfile::NamedTempFile::new()?;
    startup_script.write_all(script_body.as_bytes())?;
    startup_script.flush()?;
    let mut metadata_flag = OsString::from("--metadata-from-file=startup-script=");
    metadata_flag.push(startup_script.path().as_os_str());
    let mut create_args: Vec<OsString> = vec![
        OsString::from("compute"),
        OsString::from("instances"),
        OsString::from("create"),
        OsString::from(vm_name),
        OsString::from(&proj_flag),
        OsString::from(&zone_flag),
        OsString::from("--machine-type=e2-standard-2"),
        OsString::from("--image-family=cos-stable"),
        OsString::from("--image-project=cos-cloud"),
        OsString::from(&tags_flag),
        OsString::from(&sa_flag),
        OsString::from("--scopes=https://www.googleapis.com/auth/cloud-platform"),
        metadata_flag,
    ];
    if !public_ip {
        create_args.push(OsString::from("--no-address"));
    }
    run_gcloud(gcloud, &create_args)?;
    drop(startup_script);
    if public_ip {
        let raw_ip = run_gcloud(
            gcloud,
            [
                "compute",
                "instances",
                "describe",
                vm_name,
                &zone_flag,
                &proj_flag,
                "--format=get(networkInterfaces[0].accessConfigs[0].natIP)",
            ],
        )?;
        parse_gce_nat_ip(vm_name, &raw_ip)
    } else {
        Ok(String::new())
    }
}

const IAP_TUNNEL_CONNECT_TIMEOUT: Duration = Duration::from_millis(200);

#[derive(Clone, Copy)]
pub(super) struct IapTunnelRetry {
    pub timeout: Duration,
    pub poll_interval: Duration,
    pub retry_delay: Duration,
}

const DEFAULT_IAP_TUNNEL_RETRY: IapTunnelRetry = IapTunnelRetry {
    timeout: Duration::from_secs(180),
    poll_interval: Duration::from_millis(250),
    retry_delay: Duration::from_secs(5),
};

async fn spawn_iap_tunnel(
    gcloud: &Path,
    root: &Path,
    project_id: &str,
    zone: &str,
    vm_name: &str,
    local_port: u16,
) -> Result<(ManagedProcess, WatchedChild), BoxError> {
    spawn_iap_tunnel_with_retry(
        gcloud,
        root,
        project_id,
        zone,
        vm_name,
        local_port,
        DEFAULT_IAP_TUNNEL_RETRY,
    )
    .await
}

/// Starts `gcloud compute start-iap-tunnel` and retries if the child exits before its local port
/// begins listening (for example when IAP returns `4047: 'Failed to lookup instance'` right after
/// VM creation).
pub(super) async fn spawn_iap_tunnel_with_retry(
    gcloud: &Path,
    root: &Path,
    project_id: &str,
    zone: &str,
    vm_name: &str,
    local_port: u16,
    retry: IapTunnelRetry,
) -> Result<(ManagedProcess, WatchedChild), BoxError> {
    let log_path = root
        .join(".jj-server")
        .join(format!("{vm_name}-iap-tunnel.log"));
    let addr = SocketAddr::from((Ipv4Addr::LOCALHOST, local_port));
    let deadline = Instant::now() + retry.timeout;
    let mut attempt = 0u32;
    let exit_err = |status: std::process::ExitStatus, attempts: u32| -> BoxError {
        format!(
            "IAP tunnel ({vm_name}) exited during startup with {status} after {attempts} attempt(s) (log: {})",
            log_path.display()
        )
        .into()
    };

    loop {
        ensure_loopback_port_free(local_port)?;
        attempt += 1;
        if attempt == 1 {
            println!("==> Starting IAP TCP tunnel 127.0.0.1:{local_port} -> {vm_name}:8080...");
        } else {
            println!(
                "    Retrying IAP TCP tunnel 127.0.0.1:{local_port} -> {vm_name}:8080 (attempt {attempt})..."
            );
        }
        let mut child = spawn_bg_child(
            gcloud,
            [
                "compute",
                "start-iap-tunnel",
                vm_name,
                "8080",
                &format!("--local-host-port=127.0.0.1:{local_port}"),
                &format!("--zone={zone}"),
                &format!("--project={project_id}"),
            ],
            &[],
            &log_path,
        )?;

        let exited_status = loop {
            if let Some(status) = child.try_wait()? {
                break Some(status);
            }
            if tokio::time::timeout(
                IAP_TUNNEL_CONNECT_TIMEOUT,
                tokio::net::TcpStream::connect(addr),
            )
            .await
            .is_ok_and(|res| res.is_ok())
            {
                if let Some(status) = child.try_wait()? {
                    break Some(status);
                }
                let proc = ManagedProcess::new(child.id(), &format!("start-iap-tunnel {vm_name}"));
                let watched = WatchedChild::new(format!("IAP tunnel ({vm_name})"), child, log_path);
                return Ok((proc, watched));
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                break None;
            }
            tokio::time::sleep(retry.poll_interval.min(remaining)).await;
        };

        let Some(status) = exited_status else {
            // Reap the still-running child so a timed-out tunnel never leaks in the background.
            if let Some(status) = child.try_wait()? {
                return Err(exit_err(status, attempt));
            }
            let _ = child.kill();
            let _ = child.wait();
            return Err(format!(
                "timed out waiting for IAP tunnel ({vm_name}) to listen on 127.0.0.1:{local_port} after {}s (log: {})",
                retry.timeout.as_secs(),
                log_path.display()
            )
            .into());
        };

        if deadline.saturating_duration_since(Instant::now()) <= retry.retry_delay {
            return Err(exit_err(status, attempt));
        }
        tokio::time::sleep(retry.retry_delay).await;
    }
}
