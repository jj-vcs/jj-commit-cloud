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

output "server_image" {
  description = "The image the VM runs (empty before the first build)."
  value       = var.image
}

output "vm_name" {
  value = "${local.p}-server"
}

output "region" {
  value = var.region
}

output "zone" {
  value = var.zone
}

output "spanner_instance" {
  value = google_spanner_instance.cc.name
}

output "spanner_database" {
  value = google_spanner_database.cc.name
}

output "blob_bucket" {
  value = "gs://${google_storage_bucket.blobs.name}"
}

output "build_bucket" {
  value = "gs://${google_storage_bucket.build.name}"
}

output "image_repository" {
  description = "Artifact Registry path for server images."
  value       = "${var.region}-docker.pkg.dev/${var.project}/${google_artifact_registry_repository.images.repository_id}"
}

output "build_service_account" {
  value = google_service_account.build.email
}

output "auth_token_secret" {
  value = google_secret_manager_secret.auth_token.secret_id
}

output "tunnel_command" {
  description = "Forwards 127.0.0.1:8080 to the server through IAP."
  value       = "gcloud compute start-iap-tunnel ${local.p}-server 8080 --local-host-port=127.0.0.1:8080 --zone=${var.zone} --project=${var.project}"
}

output "token_command" {
  description = "Prints the bearer token for JJ_CC_AUTH_TOKEN."
  value       = "gcloud secrets versions access latest --secret=${google_secret_manager_secret.auth_token.secret_id} --project=${var.project}"
}
