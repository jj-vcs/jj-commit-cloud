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

# jj-cc-server on GKE Autopilot with Cloud Spanner and Cloud Storage. Run it through
# up.sh and down.sh, which add the steps OpenTofu does not do (state bucket, schema,
# auth token, image build, and kubectl apply). Works with OpenTofu >= 1.6 and Terraform >= 1.5.
terraform {
  required_version = ">= 1.5"

  required_providers {
    google = {
      source  = "hashicorp/google"
      version = "~> 8.12"
    }
  }

  # Bucket and prefix come from up.sh (`-backend-config`), so the same code works in any project.
  backend "gcs" {}
}

provider "google" {
  project = var.project
  region  = var.region
}

locals {
  p             = var.name_prefix
  labels        = { app = "jj-commit-cloud", setup = local.p }
  k8s_namespace = local.p
  k8s_sa_name   = "jj-cc-server-ksa"
}
