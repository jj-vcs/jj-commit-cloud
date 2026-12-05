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

# Repository metadata (commits, trees, operations, views). Billed by the hour while it exists;
# 100 processing units is the smallest paid size.

resource "google_spanner_instance" "cc" {
  name             = local.p
  config           = "regional-${var.region}"
  display_name     = "jj-commit-cloud (${local.p})"
  processing_units = 100
  labels           = local.labels
  depends_on       = [google_project_service.this]
}

# The tables come from server/sql/spanner_schema.sql, which up.sh applies after every apply
# (each statement is CREATE ... IF NOT EXISTS). OpenTofu therefore leaves ddl alone.
#
# Two protections while protect_data is true: deletion_protection stops OpenTofu, and
# enable_drop_protection stops everyone else (gcloud, the console, the API).
resource "google_spanner_database" "cc" {
  instance               = google_spanner_instance.cc.name
  name                   = "commit-cloud"
  deletion_protection    = var.protect_data
  enable_drop_protection = var.protect_data

  lifecycle {
    ignore_changes = [ddl]
  }
}
