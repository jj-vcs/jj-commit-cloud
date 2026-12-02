#!/usr/bin/env bash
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

# Removes everything up.sh created, including the GKE Autopilot cluster, the Spanner database
# and the blob bucket WITH their data, also after an up.sh run that failed partway. Keeps the
# enabled APIs and the OpenTofu state bucket. main() lists the steps; each step is a function
# below it.
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/common.sh"

main() {
  read_options "$@"
  check_tools
  read_current_setup          # the setup's region and tracked resources, from its state
  confirm                     # type the prefix, unless --yes
  remove_deletion_protection  # on the database and the blob bucket
  destroy_setup
  print_what_is_left
}

usage() {
  echo "Usage: deploy/gcp/tofu/down.sh --project ID [--prefix P] [-y]"
}

read_options() {
  while [ $# -gt 0 ]; do
    case "$1" in
      --project) PROJECT="$(value_of "$@")"; shift 2 ;;
      --prefix) PREFIX="$(value_of "$@")"; shift 2 ;;
      -y | --yes) ASSUME_YES=true; shift ;;
      -h | --help) usage; exit 0 ;;
      *) usage >&2; die "unknown option: $1" ;;
    esac
  done
  [ -n "$PROJECT" ] || { usage >&2; die "--project is required"; }
}

# Reads the setup's region from its state bucket so destroying needs no flags beyond --project
# and --prefix. Deleting the GKE cluster deletes all Kubernetes workloads inside it, so kubectl
# is not needed for teardown.
read_current_setup() {
  check_state_bucket
  [ -n "$STATE_BUCKET_REGION" ] \
    || die "no state bucket $(state_bucket): there is no '$PREFIX' setup in $PROJECT"
  REGION="$STATE_BUCKET_REGION"
  tofu_init
  read_state

  set_tofu_vars
  TOFU_VARS+=(-var "protect_data=false")
}

confirm() {
  [ "$ASSUME_YES" = true ] && return 0
  [ -t 0 ] || die "no terminal to confirm in; run with --yes to delete without asking"
  echo "This deletes the '$PREFIX' setup in $PROJECT, including every repository stored in it."
  local answer
  read -r -p "Type the prefix ($PREFIX) to confirm: " answer
  [ "$answer" = "$PREFIX" ] || die "not confirmed; nothing was deleted"
}

# The database and the blob bucket refuse deletion while protect_data is true, so switch it off
# on those two first: only on the ones that exist, since -target would create a missing one.
remove_deletion_protection() {
  local targets=() address
  for address in google_spanner_database.cc google_storage_bucket.blobs; do
    if in_state "$address"; then
      targets+=(-target="$address")
    fi
  done
  [ ${#targets[@]} -gt 0 ] || return 0
  step "Removing deletion protection from the database and the blob bucket"
  tofu_run apply -input=false -auto-approve "${TOFU_VARS[@]}" "${targets[@]}"
}

destroy_setup() {
  step "Deleting the setup (including the GKE Autopilot cluster)"
  tofu_run destroy -input=false -auto-approve "${TOFU_VARS[@]}"
}

print_what_is_left() {
  cat <<SUMMARY

Removed the '$PREFIX' setup from $PROJECT. Left in place:
  - the APIs it enabled (free on their own);
  - the OpenTofu state bucket. Delete it with: gcloud storage rm --recursive $(state_bucket)
SUMMARY
}

main "$@"
