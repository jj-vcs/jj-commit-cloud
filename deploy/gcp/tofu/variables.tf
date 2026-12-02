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
  description = "Region for the network, Spanner instance, buckets and image repository."
  type        = string
  default     = "europe-west3"
}

variable "zone" {
  description = "Zone of the VM, in the region. up.sh picks one that exists and keeps it."
  type        = string
  default     = ""
}

variable "name_prefix" {
  description = "Prefix for every resource name, so several setups can share a project."
  type        = string
  default     = "jj-cc"

  validation {
    condition     = can(regex("^[a-z][a-z0-9-]{0,19}[a-z0-9]$", var.name_prefix))
    error_message = "name_prefix: 2 to 21 characters, lowercase letters, digits and dashes, starting with a letter and not ending with a dash."
  }
}

variable "image" {
  description = "Server image in this setup's Artifact Registry repository, pinned by digest. Empty: no VM."
  type        = string
  default     = ""
}

variable "machine_type" {
  description = "Machine type of the server VM."
  type        = string
  default     = "e2-standard-2"
}

variable "server_running" {
  description = "false stops the VM (its disk stays, only the disk is billed)."
  type        = bool
  default     = true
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
