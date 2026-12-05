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

# Shared by up.sh, build-image.sh and down.sh: defaults, checks and the OpenTofu wrapper.
# shellcheck shell=bash disable=SC2034  # variables set here are used by the sourcing scripts

TOFU_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$TOFU_DIR/../../.." && pwd)"

PROJECT=""
REGION=""            # empty: the setup's region, or europe-west3 for a new setup
PREFIX="jj-cc"
ASSUME_YES=false
DEFAULT_REGION="europe-west3"

step() { echo "==> $*" >&2; }
die() { echo "error: $*" >&2; exit 1; }

# Empty arrays under `set -u` need bash 4.4 or later (macOS ships 3.2; `brew install bash`).
if [ "${BASH_VERSINFO[0]}" -lt 4 ] || { [ "${BASH_VERSINFO[0]}" -eq 4 ] && [ "${BASH_VERSINFO[1]}" -lt 4 ]; }; then
  die "needs bash 4.4 or later; this is bash $BASH_VERSION"
fi

# The value that follows an option: `value_of "$@"` while "$1" is the option.
value_of() {
  if [ $# -lt 2 ] || [ "${2#-}" != "$2" ]; then
    die "$1 needs a value"
  fi
  echo "$2"
}

# The OpenTofu binary; Terraform works too, since the code uses only features both support.
TOFU="$(command -v tofu || command -v terraform || true)"

tofu_run() { "$TOFU" -chdir="$TOFU_DIR" "$@"; }

check_tools() {
  [ -n "$TOFU" ] || die "needs OpenTofu (tofu) or Terraform (terraform) on PATH"
  command -v gcloud >/dev/null || die "needs the gcloud CLI on PATH"
  gcloud auth print-access-token >/dev/null 2>&1 \
    || die "gcloud is not signed in: run 'gcloud auth login'"
  gcloud auth application-default print-access-token >/dev/null 2>&1 \
    || die "OpenTofu needs Application Default Credentials: run 'gcloud auth application-default login'"
}

check_k8s_tools() {
  command -v kubectl >/dev/null \
    || die "needs kubectl on PATH (e.g. 'gcloud components install kubectl')"
  command -v gke-gcloud-auth-plugin >/dev/null \
    || die "needs gke-gcloud-auth-plugin on PATH (e.g. 'gcloud components install gke-gcloud-auth-plugin')"
}

kube_context() { echo "gke_${PROJECT}_${REGION}_${PREFIX}"; }

state_bucket() { echo "gs://${PROJECT}-${PREFIX}-tofu-state"; }

# Sets STATE_BUCKET_REGION to the state bucket's region, or to "" if the bucket does not exist.
# The bucket is created in the setup's region, so this is how later runs know the region.
# Bucket names are global: refuse a bucket that belongs to another project.
check_state_bucket() {
  local details project_number
  STATE_BUCKET_REGION=""
  if ! details="$(gcloud storage buckets describe "$(state_bucket)" --raw \
    --format='value(projectNumber,location)' 2>&1)"; then
    case "$details" in
      *"not found: 404"*) return 0 ;;
      *) die "cannot read $(state_bucket): $details" ;;
    esac
  fi
  project_number="$(gcloud projects describe "$PROJECT" --format='value(projectNumber)')"
  [ "${details%%$'\t'*}" = "$project_number" ] \
    || die "$(state_bucket) belongs to another project; choose another --prefix"
  STATE_BUCKET_REGION="$(echo "${details#*$'\t'}" | tr '[:upper:]' '[:lower:]')"
}

# Connects OpenTofu to this setup's state in the state bucket. Each setup gets its own OpenTofu
# working directory, so scripts running for two setups at once cannot use each other's state.
tofu_init() {
  export TF_DATA_DIR="$TOFU_DIR/.terraform/$PROJECT-$PREFIX"
  tofu_run init -input=false -reconfigure \
    -backend-config="bucket=${PROJECT}-${PREFIX}-tofu-state" \
    -backend-config="prefix=${PREFIX}" >/dev/null
}

# Sets STATE_RESOURCES to the resource addresses in the setup's state, one per line. Stops the
# script if OpenTofu fails, so a failed read never looks like an empty setup.
read_state() { STATE_RESOURCES="$(tofu_run state list)"; }

# Whether the address in $1 is in the state read by read_state.
in_state() { grep -qxF "$1" <<<"$STATE_RESOURCES"; }

# The members that may read the token, one per line. Their grants are in the state under
# addresses like google_secret_manager_secret_iam_member.token_readers["user:a@b.c"].
token_readers_in_state() {
  sed -n 's/^google_secret_manager_secret_iam_member\.token_readers\["\(.*\)"\]$/\1/p' \
    <<<"$STATE_RESOURCES"
}

# Variables every plan, apply and destroy needs. Callers append to TOFU_VARS.
set_tofu_vars() {
  TOFU_VARS=(-var "project=$PROJECT" -var "region=$REGION" -var "name_prefix=$PREFIX")
}

# The gcloud account running this script, as an IAM member ("user:..." or "serviceAccount:...").
current_member() {
  local account
  account="$(gcloud config get-value account 2>/dev/null)"
  [ -n "$account" ] || die "no gcloud account is set: run 'gcloud auth login'"
  case "$account" in
    *.gserviceaccount.com) echo "serviceAccount:$account" ;;
    *) echo "user:$account" ;;
  esac
}

# Turns lines into an OpenTofu list of strings: a, b -> ["a","b"].
tofu_list() {
  local items=() line
  while IFS= read -r line; do
    [ -n "$line" ] && items+=("\"$line\"")
  done
  (IFS=,; echo "[${items[*]}]")
}

# tofu apply, asking for confirmation unless --yes was given.
tofu_apply() {
  local flags=(-input=false)
  if [ "$ASSUME_YES" = true ]; then
    flags+=(-auto-approve)
  fi
  tofu_run apply "${flags[@]}" "${TOFU_VARS[@]}" "$@"
}
