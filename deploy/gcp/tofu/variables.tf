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

variable "project" {
  description = "Google Cloud project ID. Billing must be enabled."
  type        = string
}

variable "region" {
  description = "Region for the network, GKE Autopilot cluster, Spanner instance, buckets and image repository."
  type        = string
  default     = "europe-west3"
}

variable "name_prefix" {
  description = "Prefix for every resource name (and the Kubernetes namespace), so several setups can share a project."
  type        = string
  default     = "jj-cc"

  validation {
    condition     = can(regex("^[a-z][a-z0-9-]{0,19}[a-z0-9]$", var.name_prefix))
    error_message = "name_prefix: 2 to 21 characters, lowercase letters, digits and dashes, starting with a letter and not ending with a dash."
  }
}

variable "protect_data" {
  description = "Protects the Spanner database and the blob bucket from deletion. down.sh sets false before it deletes."
  type        = bool
  default     = true
}

variable "token_readers" {
  description = "Members that may read the bearer token, such as \"user:you@example.com\". up.sh keeps the existing ones and adds the account that runs it."
  type        = list(string)
  default     = []
}
