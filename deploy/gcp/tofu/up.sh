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

# Sets up jj-cc-server on Compute Engine with Cloud Spanner and Cloud Storage. Safe to run again:
# it changes only what differs, finishes a run that failed partway, and restarts a VM whose
# server is not running. main() lists the steps; each step is a function below it.
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/common.sh"

main() {
  read_options "$@"
  check_tools
  prepare_state_bucket   # the APIs OpenTofu needs, the state bucket, the setup's region
  read_current_setup     # deployed image and zone, the VM's last start, the server's last report
  choose_zone            # as given, as deployed, or the region's first zone
  check_image_option     # --image must be in the setup's own repository
  apply_setup            # everything except a new VM
  apply_schema           # server/sql/spanner_schema.sql
  create_token_once      # openssl -> Secret Manager
  deploy_image           # given, deployed, newest built, or built now
  ensure_server_running  # wait for a new boot, or restart a VM left not running
  print_next_steps
}

usage() {
  cat <<'USAGE'
Usage: deploy/gcp/tofu/up.sh --project ID [options]

  --project ID          Google Cloud project (billing enabled)
  --prefix P            prefix of every resource name (default: jj-cc)
  --region R            region of a new setup (default: europe-west3); later runs keep it
  --zone Z              zone of the VM (default: the VM's zone, or the region's first zone)
  --image URI           run this image from the setup's own repository instead of building one
  --rebuild             build a new image from this checkout
  --machine-type T      VM machine type (default: e2-standard-2)
  --token-reader M      also let M read the bearer token, e.g. user:alice@example.com (repeatable)
  --stop                stop the VM, keeping everything else (start it again with up.sh)
  -y, --yes             apply without asking

Needs gcloud (signed in, with Application Default Credentials) and OpenTofu or Terraform.
USAGE
}

image=""          # --image, then the image this run deploys
rebuild=false     # --rebuild
running=true      # false with --stop
machine_type=""   # --machine-type
new_readers=()    # --token-reader

read_options() {
  while [ $# -gt 0 ]; do
    case "$1" in
      --project) PROJECT="$(value_of "$@")"; shift 2 ;;
      --prefix) PREFIX="$(value_of "$@")"; shift 2 ;;
      --region) REGION="$(value_of "$@")"; shift 2 ;;
      --zone) ZONE="$(value_of "$@")"; shift 2 ;;
      --image) image="$(value_of "$@")"; shift 2 ;;
      --rebuild) rebuild=true; shift ;;
      --machine-type) machine_type="$(value_of "$@")"; shift 2 ;;
      --token-reader) new_readers+=("$(value_of "$@")"); shift 2 ;;
      --stop) running=false; shift ;;
      -y | --yes) ASSUME_YES=true; shift ;;
      -h | --help) usage; exit 0 ;;
      *) usage >&2; die "unknown option: $1" ;;
    esac
  done
  [ -n "$PROJECT" ] || { usage >&2; die "--project is required"; }
  if [ -n "$image" ] && [ "$rebuild" = true ]; then
    die "--image and --rebuild exclude each other"
  fi
}

# Enables the APIs OpenTofu needs before it can enable the others, and creates the state bucket.
# The bucket is created in the setup's region, which is how later runs know the region.
prepare_state_bucket() {
  step "Enabling the Service Usage, Resource Manager and Compute Engine APIs in $PROJECT"
  gcloud services enable serviceusage.googleapis.com cloudresourcemanager.googleapis.com \
    compute.googleapis.com --project="$PROJECT"

  check_state_bucket
  if [ -n "$STATE_BUCKET_REGION" ]; then
    if [ -n "$REGION" ] && [ "$REGION" != "$STATE_BUCKET_REGION" ]; then
      die "the '$PREFIX' setup is in $STATE_BUCKET_REGION; for another region, use another --prefix"
    fi
    REGION="$STATE_BUCKET_REGION"
  else
    REGION="${REGION:-$DEFAULT_REGION}"
    step "Creating the OpenTofu state bucket $(state_bucket) in $REGION"
    gcloud storage buckets create "$(state_bucket)" --project="$PROJECT" --location="$REGION" \
      --uniform-bucket-level-access --public-access-prevention
  fi
  gcloud storage buckets update "$(state_bucket)" --versioning
  tofu_init
}

deployed_image=""   # the image the VM runs, or "" if there is no VM
deployed_zone=""    # the VM's zone, or "" if there is no VM
vm_before=""        # the VM's id and last start time before this run, or "" if there is no VM
report_before=""    # the startup script's last report before this run

read_current_setup() {
  read_state
  if in_state 'google_compute_instance.server[0]'; then
    deployed_image="$(tofu_run output -raw server_image)"
    deployed_zone="$(tofu_run output -raw zone)"
    vm_before="$(vm_start "$deployed_zone")"
    report_before="$(server_report "$deployed_zone")"
  fi
}

choose_zone() {
  ZONE="${ZONE:-$deployed_zone}"
  if [ -z "$ZONE" ]; then
    ZONE="$(gcloud compute zones list --project="$PROJECT" --filter="region:$REGION AND status=UP" \
      --sort-by=name --limit=1 --format='value(name)')"
    [ -n "$ZONE" ] || die "found no zone in region $REGION"
  fi
}

# The server may pull only from the setup's own repository. Checked before anything is applied.
check_image_option() {
  local repository
  repository="$(image_repository)"
  if [ -n "$image" ] && [ "${image#"$repository/"}" = "$image" ]; then
    die "--image must be in this setup's repository, $repository (the only one the server may pull from)"
  fi
}

# Applies everything as it should be, with the VM's current image. On the first run there is no
# image yet, so this creates everything except the VM.
apply_setup() {
  # Everyone who could read the token before, whoever runs this, and --token-reader.
  local readers
  readers="$( { token_readers_in_state; current_member; printf '%s\n' "${new_readers[@]}"; } \
    | sort -u | tofu_list)"

  set_tofu_vars
  TOFU_VARS+=(-var "server_running=$running" -var "token_readers=$readers")
  if [ -n "$machine_type" ]; then
    TOFU_VARS+=(-var "machine_type=$machine_type")
  fi

  step "Applying the setup"
  tofu_apply -var "image=$deployed_image"
}

# Creates the tables. Every statement is CREATE ... IF NOT EXISTS, so this is safe to repeat.
apply_schema() {
  local instance database
  instance="$(tofu_run output -raw spanner_instance)"
  database="$(tofu_run output -raw spanner_database)"
  step "Applying server/sql/spanner_schema.sql to $instance/$database"
  gcloud spanner databases ddl update "$database" --instance="$instance" --project="$PROJECT" \
    --ddl-file="$REPO_ROOT/server/sql/spanner_schema.sql"
}

# Generates the bearer token if there is none. It goes straight from openssl to Secret Manager.
create_token_once() {
  local secret versions
  secret="$(tofu_run output -raw auth_token_secret)"
  versions="$(gcloud secrets versions list "$secret" --project="$PROJECT" \
    --filter='state:ENABLED' --format='value(name)')"
  if [ -z "$versions" ]; then
    step "Generating the bearer token in Secret Manager ($secret)"
    openssl rand -hex 32 | gcloud secrets versions add "$secret" --project="$PROJECT" --data-file=-
  fi
}

# Picks the image (given, deployed, the newest built earlier, or built now) and creates or
# replaces the VM if it differs. Reusing an earlier build helps after a run that failed later.
deploy_image() {
  # --stop before there is any VM: nothing to deploy.
  if [ "$running" = false ] && [ -z "$deployed_image" ]; then
    return 0
  fi

  if [ -z "$image" ] && [ "$rebuild" = false ]; then
    image="$deployed_image"
  fi
  if [ -z "$image" ] && [ "$rebuild" = false ]; then
    image="$(newest_image "$(image_repository)/jj-cc-server")"
  fi
  if [ -z "$image" ]; then
    image="$("$TOFU_DIR/build-image.sh" --project "$PROJECT" --prefix "$PREFIX")"
  fi

  if [ "$image" != "$deployed_image" ]; then
    step "Deploying the server VM with $image"
    tofu_apply -var "image=$image"
  fi
}

# If this run created, replaced, started or restarted the VM (any change to its id or last start
# time), wait for the new boot's report. If it left the VM alone and its server is not running,
# restart the VM so its startup script runs again.
ensure_server_running() {
  [ "$running" = true ] || return 0
  if [ "$(vm_start "$ZONE")" = "$vm_before" ]; then
    if [ "$(state_of "$report_before")" = running ]; then
      return 0
    fi
    step "jj-cc-server is not running on $(vm_name); restarting the VM to start it again"
    gcloud compute instances reset "$(vm_name)" --zone="$ZONE" --project="$PROJECT"
  fi
  wait_for_new_report "$report_before"
}

print_next_steps() {
  if [ "$running" = false ]; then
    echo "The VM is stopped; Spanner and the buckets keep their data (and Spanner keeps billing)."
    echo "Start it again with: deploy/gcp/tofu/up.sh --project $PROJECT --prefix $PREFIX"
    return 0
  fi
  local instance database bucket tunnel token
  instance="$(tofu_run output -raw spanner_instance)"
  database="$(tofu_run output -raw spanner_database)"
  bucket="$(tofu_run output -raw blob_bucket)"
  tunnel="$(tofu_run output -raw tunnel_command)"
  token="$(tofu_run output -raw token_command)"
  cat <<SUMMARY

jj-cc-server runs on $(vm_name) ($ZONE), with Cloud Spanner $instance/$database and $bucket.

1. Open a tunnel to it, and leave it running:
     $tunnel
2. In another terminal, point the jj client at it and run the smoke test:
     export SERVER=http://127.0.0.1:8080 JJ_CC_USE_DAEMON=0
     export JJ_CC_AUTH_TOKEN="\$($token)"
     cargo xtask smoke --server "\$SERVER" --jj-bin target/release/jj

deploy/gcp/tofu/README.md has the scenarios to try next. Later runs remember the region and zone:
  Stop the VM:      deploy/gcp/tofu/up.sh --project $PROJECT --prefix $PREFIX --stop
  Remove the setup: deploy/gcp/tofu/down.sh --project $PROJECT --prefix $PREFIX
SUMMARY
}

# --- Helpers for the steps above ---

vm_name() { echo "$PREFIX-server"; }

image_repository() { echo "$REGION-docker.pkg.dev/$PROJECT/$PREFIX"; }

# The VM's id and last start time in the zone in $1, or "" if there is no VM there. Both change
# when the VM is replaced, started or restarted.
vm_start() {
  gcloud compute instances describe "$(vm_name)" --zone="$1" --project="$PROJECT" \
    --format='value(id,lastStartTimestamp)' 2>/dev/null || true
}

# The newest image in an Artifact Registry package, pinned by digest, or "" if there is none.
newest_image() {
  gcloud artifacts docker images list "$1" --project="$PROJECT" \
    --sort-by=~UPDATE_TIME --limit=1 --format='value[separator="@"](package,version)'
}

# The startup script's latest report on the VM in the zone in $1, "<state> <boot id>"; "" before
# its first report.
server_report() {
  gcloud compute instances get-guest-attributes "$(vm_name)" --zone="$1" --project="$PROJECT" \
    --query-path=jj-cc/status --format='value(value)' 2>/dev/null || true
}

# The state part of a report: "running" from "running 3f2a...".
state_of() { echo "${1%% *}"; }

# Waits until a boot other than the one reported in $1 reports "running" or "failed".
wait_for_new_report() {
  local report vm_log
  vm_log="gcloud compute instances get-serial-port-output $(vm_name) --zone=$ZONE --project=$PROJECT"
  step "Waiting for jj-cc-server to start on $(vm_name) (up to 10 minutes)"
  for _ in $(seq 1 40); do
    report="$(server_report "$ZONE")"
    if [ "$report" != "$1" ]; then
      case "$(state_of "$report")" in
        running) return 0 ;;
        failed) die "jj-cc-server failed to start; see the VM log: $vm_log" ;;
      esac
    fi
    sleep 15
  done
  die "jj-cc-server did not start within 10 minutes; see the VM log: $vm_log"
}

main "$@"
