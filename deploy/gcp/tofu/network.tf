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

# VPC-native network for GKE Autopilot with private nodes. Nodes have no public IPs and reach
# Google APIs (Spanner, Cloud Storage, Artifact Registry, Secret Manager) through Private Google
# Access; clients reach the ClusterIP service through `kubectl port-forward`.

resource "google_compute_network" "cc" {
  name                    = "${local.p}-vpc"
  auto_create_subnetworks = false
  depends_on              = [google_project_service.this]
}

resource "google_compute_subnetwork" "cc" {
  name                     = "${local.p}-subnet"
  network                  = google_compute_network.cc.id
  region                   = var.region
  ip_cidr_range            = "10.20.0.0/22"
  private_ip_google_access = true

  # GKE Autopilot assigns a /26 pod block per node; /16 supports up to 1,024 nodes.
  secondary_ip_range {
    range_name    = "${local.p}-pods"
    ip_cidr_range = "10.24.0.0/16"
  }

  secondary_ip_range {
    range_name    = "${local.p}-services"
    ip_cidr_range = "10.25.0.0/20"
  }
}
