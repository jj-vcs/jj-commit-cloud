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

# Three service accounts, no keys (pods use GKE Workload Identity; nodes and Cloud Build get
# tokens from Google). Every data and image grant is scoped to this setup's own resources:
#
#   server: read and write its Spanner database and blob bucket (via Workload Identity)
#   node:   default GKE node permissions plus pull images from this setup's Artifact Registry repo
#   build:  push images, read and write the build bucket, write build logs
#
# The Kubernetes ServiceAccount's direct Workload Identity principal reads the bearer token from
# Secret Manager through GKE's managed Secret Manager CSI add-on. The members in token_readers
# (at least whoever runs up.sh) may also read the token.

data "google_project" "current" {
  project_id = var.project
}

resource "google_service_account" "server" {
  account_id   = "${local.p}-server"
  display_name = "jj-cc-server (${local.p})"
  depends_on   = [google_project_service.this]
}

resource "google_service_account" "node" {
  account_id   = "${local.p}-node"
  display_name = "jj-cc GKE Autopilot nodes (${local.p})"
  depends_on   = [google_project_service.this]
}

resource "google_service_account" "build" {
  account_id   = "${local.p}-build"
  display_name = "jj-cc-server image build (${local.p})"
  depends_on   = [google_project_service.this]
}

# The bearer token clients send. OpenTofu creates the secret only; up.sh adds the token itself,
# so the token never appears in OpenTofu state.
resource "google_secret_manager_secret" "auth_token" {
  secret_id  = "${local.p}-auth-token"
  labels     = local.labels
  depends_on = [google_project_service.this]

  replication {
    auto {}
  }
}

resource "google_spanner_database_iam_member" "server" {
  instance = google_spanner_instance.cc.name
  database = google_spanner_database.cc.name
  role     = "roles/spanner.databaseUser"
  member   = google_service_account.server.member
}

resource "google_storage_bucket_iam_member" "server_blobs" {
  bucket = google_storage_bucket.blobs.name
  role   = "roles/storage.objectUser"
  member = google_service_account.server.member
}

# Lets pods running as the Kubernetes ServiceAccount impersonate google_service_account.server
# for Spanner and Cloud Storage. Depends on the cluster so the project's Workload Identity pool
# (`<project>.svc.id.goog`) exists in a brand-new GCP project.
resource "google_service_account_iam_member" "server_workload_identity" {
  service_account_id = google_service_account.server.name
  role               = "roles/iam.workloadIdentityUser"
  member             = "serviceAccount:${var.project}.svc.id.goog[${local.k8s_namespace}/${local.k8s_sa_name}]"
  depends_on         = [google_container_cluster.cc]
}

# GKE's managed Secret Manager CSI add-on (`secrets-store-gke.csi.k8s.io`) authenticates as the
# Kubernetes ServiceAccount's direct Workload Identity Federation principal.
resource "google_secret_manager_secret_iam_member" "server_token" {
  secret_id  = google_secret_manager_secret.auth_token.id
  role       = "roles/secretmanager.secretAccessor"
  member     = "principal://iam.googleapis.com/projects/${data.google_project.current.number}/locations/global/workloadIdentityPools/${var.project}.svc.id.goog/subject/ns/${local.k8s_namespace}/sa/${local.k8s_sa_name}"
  depends_on = [google_container_cluster.cc]
}

resource "google_secret_manager_secret_iam_member" "token_readers" {
  for_each = toset(var.token_readers)

  secret_id = google_secret_manager_secret.auth_token.id
  role      = "roles/secretmanager.secretAccessor"
  member    = each.value
}

# Minimum role required for a custom GKE node service account (logging, monitoring, metadata).
resource "google_project_iam_member" "node_default" {
  project = var.project
  role    = "roles/container.defaultNodeServiceAccount"
  member  = google_service_account.node.member
}

# On GKE, kubelet pulls container images using the node service account (not pod Workload Identity).
resource "google_artifact_registry_repository_iam_member" "node_pull" {
  repository = google_artifact_registry_repository.images.name
  location   = var.region
  role       = "roles/artifactregistry.reader"
  member     = google_service_account.node.member
}

resource "google_artifact_registry_repository_iam_member" "build_push" {
  repository = google_artifact_registry_repository.images.name
  location   = var.region
  role       = "roles/artifactregistry.writer"
  member     = google_service_account.build.member
}

# Cloud Build checks that a build's own service account can read the source and log bucket
# itself (storage.buckets.get), not only its objects.
resource "google_storage_bucket_iam_member" "build_bucket" {
  for_each = toset(["roles/storage.objectAdmin", "roles/storage.legacyBucketReader"])

  bucket = google_storage_bucket.build.name
  role   = each.value
  member = google_service_account.build.member
}

resource "google_project_iam_member" "build_log_writer" {
  project = var.project
  role    = "roles/logging.logWriter"
  member  = google_service_account.build.member
}
