# Copyright 2026 Google LLC
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     https://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# Regional GKE Autopilot cluster hosting jj-cc-server. OpenTofu owns the cluster and GCP
# resources; up.sh applies the Kubernetes manifests (k8s.yaml.tmpl) via kubectl so Kubernetes
# provider bootstrap and secret state never couple to cluster creation.

resource "google_container_cluster" "cc" {
  name             = local.p
  location         = var.region
  enable_autopilot = true
  resource_labels  = local.labels

  network    = google_compute_network.cc.id
  subnetwork = google_compute_subnetwork.cc.id

  ip_allocation_policy {
    cluster_secondary_range_name  = "${local.p}-pods"
    services_secondary_range_name = "${local.p}-services"
  }

  # Worker nodes have no public IPs and reach Google APIs through Private Google Access.
  # The control plane remains reachable over HTTPS so `kubectl port-forward` works from a
  # workstation without a bastion or VPN.
  private_cluster_config {
    enable_private_nodes    = true
    enable_private_endpoint = false
    master_ipv4_cidr_block  = "172.16.0.0/28"
  }

  # Use this setup's dedicated node SA rather than the project's default Compute Engine SA.
  cluster_autoscaling {
    auto_provisioning_defaults {
      service_account = google_service_account.node.email
      oauth_scopes    = ["https://www.googleapis.com/auth/cloud-platform"]
    }
  }

  # Enables the managed Secret Manager CSI add-on (`secrets-store-gke.csi.k8s.io`), so pods
  # mount the bearer token directly into tmpfs without storing it in Kubernetes etcd or OpenTofu
  # state.
  secret_manager_config {
    enabled = true
  }

  # The cluster is stateless compute (repository data lives in Spanner and Cloud Storage, which
  # carry protect_data guards). Provider v6+ defaults deletion_protection to true, which would
  # block down.sh.
  deletion_protection = false

  depends_on = [
    google_project_service.this,
    google_project_iam_member.node_default,
    google_artifact_registry_repository_iam_member.node_pull,
  ]
}
