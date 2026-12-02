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

# File contents: one object per file under blobs/. While protect_data is true, the bucket
# cannot be deleted with objects in it, and deleted objects stay recoverable for 7 days. down.sh
# turns both off first, so nothing stays billed after it.
resource "google_storage_bucket" "blobs" {
  name                        = "${var.project}-${local.p}-blobs"
  location                    = upper(var.region)
  uniform_bucket_level_access = true
  public_access_prevention    = "enforced"
  force_destroy               = !var.protect_data
  labels                      = local.labels

  soft_delete_policy {
    retention_duration_seconds = var.protect_data ? 7 * 24 * 3600 : 0
  }

  depends_on = [google_project_service.this]
}

# Cloud Build's uploaded sources and logs for the image build. Kept for 7 days.
resource "google_storage_bucket" "build" {
  name                        = "${var.project}-${local.p}-build"
  location                    = upper(var.region)
  uniform_bucket_level_access = true
  public_access_prevention    = "enforced"
  force_destroy               = true
  labels                      = local.labels

  soft_delete_policy {
    retention_duration_seconds = 0
  }

  lifecycle_rule {
    condition {
      age = 7
    }
    action {
      type = "Delete"
    }
  }

  depends_on = [google_project_service.this]
}

# Server images, built by build-image.sh. Only the 3 newest are kept.
resource "google_artifact_registry_repository" "images" {
  repository_id          = local.p
  location               = var.region
  format                 = "DOCKER"
  description            = "jj-cc-server images (${local.p})"
  labels                 = local.labels
  cleanup_policy_dry_run = false
  depends_on             = [google_project_service.this]

  cleanup_policies {
    id     = "keep-3-newest"
    action = "KEEP"
    most_recent_versions {
      keep_count = 3
    }
  }

  cleanup_policies {
    id     = "delete-older"
    action = "DELETE"
    condition {
      tag_state = "ANY"
    }
  }
}
