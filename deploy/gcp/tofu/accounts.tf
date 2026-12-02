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

# Two service accounts, no keys (the VM and Cloud Build get tokens from Google). Every grant is
# scoped to this setup's own resources, except writing logs.
#
#   server: read and write its database and blob bucket, read its token, pull images
#   build:  push images, read and write the build bucket
#
# The members in token_readers (at least whoever runs up.sh) may read the token.

resource "google_service_account" "server" {
  account_id   = "${local.p}-server"
  display_name = "jj-cc-server (${local.p})"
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

resource "google_secret_manager_secret_iam_member" "server_token" {
  secret_id = google_secret_manager_secret.auth_token.id
  role      = "roles/secretmanager.secretAccessor"
  member    = google_service_account.server.member
}

resource "google_secret_manager_secret_iam_member" "token_readers" {
  for_each = toset(var.token_readers)

  secret_id = google_secret_manager_secret.auth_token.id
  role      = "roles/secretmanager.secretAccessor"
  member    = each.value
}

resource "google_artifact_registry_repository_iam_member" "server_pull" {
  repository = google_artifact_registry_repository.images.name
  location   = var.region
  role       = "roles/artifactregistry.reader"
  member     = google_service_account.server.member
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

resource "google_project_iam_member" "log_writer" {
  for_each = {
    server = google_service_account.server.member
    build  = google_service_account.build.member
  }

  project = var.project
  role    = "roles/logging.logWriter"
  member  = each.value
}
