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

# The VM has no public IP. Clients reach it through an IAP TCP tunnel. The VM reaches Google
# APIs (Spanner, Cloud Storage, Artifact Registry, Secret Manager, gcr.io) through Private
# Google Access; it has no other internet access.

resource "google_compute_network" "cc" {
  name                    = "${local.p}-vpc"
  auto_create_subnetworks = false
  depends_on              = [google_project_service.this]
}

resource "google_compute_subnetwork" "cc" {
  name                     = "${local.p}-subnet"
  network                  = google_compute_network.cc.id
  region                   = var.region
  ip_cidr_range            = "10.20.0.0/24"
  private_ip_google_access = true
}

# Only Google's IAP range may connect, and only to the server VM: SSH and the gRPC port.
resource "google_compute_firewall" "iap" {
  name          = "${local.p}-allow-iap"
  network       = google_compute_network.cc.id
  direction     = "INGRESS"
  source_ranges = ["35.235.240.0/20"]
  target_tags   = ["${local.p}-server"]

  allow {
    protocol = "tcp"
    ports    = ["22", "8080"]
  }
}
