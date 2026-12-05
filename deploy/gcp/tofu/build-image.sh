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

# Builds the jj-cc-server image from this checkout with Cloud Build, using the setup's own build
# account and bucket, and prints the image pinned by digest. Called by up.sh; needs the base
# setup (up.sh creates it before calling this).
#
# Usage: build-image.sh --project ID [--prefix P]
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/common.sh"

while [ $# -gt 0 ]; do
  case "$1" in
    --project) PROJECT="$(value_of "$@")"; shift 2 ;;
    --prefix) PREFIX="$(value_of "$@")"; shift 2 ;;
    *) die "unknown option: $1" ;;
  esac
done
[ -n "$PROJECT" ] || die "--project is required"
check_tools
tofu_init

repository="$(tofu_run output -raw image_repository)"
build_bucket="$(tofu_run output -raw build_bucket)"
build_account="$(tofu_run output -raw build_service_account)"
tag="$repository/jj-cc-server:$(date -u +%Y%m%d-%H%M%S)"

# deploy/gcp/cloudbuild.yaml runs `docker build` with BuildKit, which the Dockerfile needs.
# gcloud uploads the checkout without what .gcloudignore excludes (such as target/ and .terraform/).
step "Building $tag with Cloud Build (about 7 to 11 minutes)"
cd "$REPO_ROOT"
gcloud builds submit . \
  --project="$PROJECT" \
  --config=deploy/gcp/cloudbuild.yaml \
  --substitutions="_IMAGE=$tag" \
  --service-account="projects/$PROJECT/serviceAccounts/$build_account" \
  --gcs-source-staging-dir="$build_bucket/source" \
  --gcs-log-dir="$build_bucket/logs" \
  --machine-type=e2-highcpu-8 >&2

digest="$(gcloud artifacts docker images describe "$tag" --project="$PROJECT" \
  --format='value(image_summary.digest)')"
[ -n "$digest" ] || die "could not read the digest of $tag"

# Pin by digest, so the VM runs exactly this build.
echo "${tag%:*}@$digest"
