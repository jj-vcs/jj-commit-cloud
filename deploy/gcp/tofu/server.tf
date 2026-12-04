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

# The server VM: Container-Optimized OS running the jj-cc-server image. It exists only once
# there is an image. A new image replaces the VM, because the startup script is part of it;
# nothing is lost, since all data is in Spanner and Cloud Storage.

locals {
  # Reads the bearer token at boot. Pinned by digest; the tag shows the gcloud version.
  cli_image = "gcr.io/google.com/cloudsdktool/google-cloud-cli:594.0.1-slim@sha256:934bb306bc5a5e103baaf1f95d39d2ccc7e8bf0c778f6450ad7574783203df3b"
}

resource "google_compute_instance" "server" {
  count = var.image == "" ? 0 : 1

  name                      = "${local.p}-server"
  machine_type              = var.machine_type
  zone                      = var.zone
  tags                      = ["${local.p}-server"]
  labels                    = local.labels
  desired_status            = var.server_running ? "RUNNING" : "TERMINATED"
  allow_stopping_for_update = true

  boot_disk {
    initialize_params {
      image = "cos-cloud/cos-stable"
      size  = 20
      type  = "pd-balanced"
    }
  }

  network_interface {
    subnetwork = google_compute_subnetwork.cc.id
  }

  service_account {
    email  = google_service_account.server.email
    scopes = ["cloud-platform"]
  }

  shielded_instance_config {
    enable_secure_boot = true
  }

  metadata = {
    enable-oslogin          = "TRUE"
    enable-guest-attributes = "TRUE" # the startup script reports its progress here
    google-logging-enabled  = "true"
  }

  metadata_startup_script = templatefile("${path.module}/startup.sh.tftpl", {
    image          = var.image
    cli_image      = local.cli_image
    registry_host  = "${var.region}-docker.pkg.dev"
    project        = var.project
    token_secret   = google_secret_manager_secret.auth_token.secret_id
    spanner_db_uri = "projects/${var.project}/instances/${google_spanner_instance.cc.name}/databases/${google_spanner_database.cc.name}"
    gcs_bucket     = "gs://${google_storage_bucket.blobs.name}"
  })

  lifecycle {
    # A newer Container-Optimized OS release must not replace a running VM.
    ignore_changes = [boot_disk[0].initialize_params[0].image]

    precondition {
      condition     = var.zone != ""
      error_message = "zone must be set for the VM (up.sh sets it)."
    }
  }

  depends_on = [
    google_spanner_database_iam_member.server,
    google_storage_bucket_iam_member.server_blobs,
    google_secret_manager_secret_iam_member.server_token,
    google_artifact_registry_repository_iam_member.server_pull,
  ]
}
