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

# Sets up jj-cc-server on GKE Autopilot with Cloud Spanner and Cloud Storage. Safe to run again:
# it changes only what differs, finishes a run that failed partway, and rolls out image or
# replica updates without recreating the cluster. main() lists the steps; each step is a function
# below it.
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/common.sh"

main() {
  read_options "$@"
  check_tools
  check_k8s_tools
  prepare_state_bucket   # the APIs OpenTofu needs, the state bucket, the setup's region
  check_image_option     # --image must be in the setup's own repository
  apply_setup            # VPC, Spanner, buckets, Artifact Registry, IAM, GKE Autopilot cluster
  apply_schema           # server/sql/spanner_schema.sql
  create_token_once      # openssl -> Secret Manager
  deploy_workload        # build/reuse image, render k8s.yaml.tmpl, kubectl apply + rollout status
  print_next_steps
}

usage() {
  cat <<'USAGE'
Usage: deploy/gcp/tofu/up.sh --project ID [options]

  --project ID          Google Cloud project (billing enabled)
  --prefix P            prefix of every resource name and K8s namespace (default: jj-cc)
  --region R            region of a new setup (default: europe-west3); later runs keep it
  --image URI           run this image from the setup's own repository instead of building one
  --rebuild             build a new image from this checkout
  --replicas N          number of jj-cc-server replicas (default: 2)
  --token-reader M      also let M read the bearer token, e.g. user:alice@example.com (repeatable)
  --stop                scale jj-cc-server to 0 replicas, keeping the cluster and data
  -y, --yes             apply without asking

Needs gcloud (signed in, with Application Default Credentials), OpenTofu or Terraform, kubectl,
and gke-gcloud-auth-plugin.
USAGE
}

image=""          # --image, then the image this run deploys
rebuild=false     # --rebuild
running=true      # false with --stop
replicas="2"      # --replicas
replicas_set=false
new_readers=()    # --token-reader

read_options() {
  while [ $# -gt 0 ]; do
    case "$1" in
      --project) PROJECT="$(value_of "$@")"; shift 2 ;;
      --prefix) PREFIX="$(value_of "$@")"; shift 2 ;;
      --region) REGION="$(value_of "$@")"; shift 2 ;;
      --image) image="$(value_of "$@")"; shift 2 ;;
      --rebuild) rebuild=true; shift ;;
      --replicas) replicas="$(value_of "$@")"; replicas_set=true; shift 2 ;;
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
  if ! [[ "$replicas" =~ ^[0-9]+$ ]]; then
    die "--replicas must be a non-negative integer (got '$replicas')"
  fi
  if [ "$running" = false ] && [ "$replicas_set" = true ] && [ "$replicas" -ne 0 ]; then
    die "--stop and --replicas $replicas exclude each other"
  fi
  if [ "$running" = false ]; then
    replicas=0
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

# The cluster's node SA may pull only from the setup's own repository. Checked before apply.
check_image_option() {
  local repository
  repository="$(image_repository)"
  if [ -n "$image" ] && [ "${image#"$repository/"}" = "$image" ]; then
    die "--image must be in this setup's repository, $repository (the only one the cluster may pull from)"
  fi
}

# Applies all GCP infrastructure, including the GKE Autopilot cluster.
apply_setup() {
  read_state
  # Everyone who could read the token before, whoever runs this, and --token-reader.
  local readers
  readers="$( { token_readers_in_state; current_member; printf '%s\n' "${new_readers[@]}"; } \
    | sort -u | tofu_list)"

  set_tofu_vars
  TOFU_VARS+=(-var "token_readers=$readers")

  step "Applying the GCP and GKE Autopilot infrastructure"
  tofu_apply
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

# Fetches GKE credentials, picks or builds the server image, renders k8s.yaml.tmpl, applies it
# to the pinned cluster context, and waits for the Deployment rollout to finish.
deploy_workload() {
  local cluster ctx namespace ksa server_sa spanner_uri bucket token_secret deployed_image
  cluster="$(tofu_run output -raw cluster_name)"
  namespace="$(tofu_run output -raw k8s_namespace)"
  ksa="$(tofu_run output -raw k8s_service_account)"
  server_sa="$(tofu_run output -raw server_service_account)"
  spanner_uri="$(tofu_run output -raw spanner_database_uri)"
  bucket="$(tofu_run output -raw blob_bucket)"
  token_secret="$(tofu_run output -raw auth_token_secret)"
  ctx="$(kube_context)"

  step "Configuring kubectl credentials for GKE cluster $cluster ($REGION)"
  gcloud container clusters get-credentials "$cluster" --region="$REGION" --project="$PROJECT"

  deployed_image="$(kubectl --context="$ctx" --namespace="$namespace" get deployment jj-cc-server \
    -o jsonpath='{.spec.template.spec.containers[0].image}' 2>/dev/null || true)"

  # --stop before any workload has been deployed: nothing to scale down.
  if [ "$replicas" -eq 0 ] && [ -z "$deployed_image" ]; then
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

  step "Applying Kubernetes manifests (namespace=$namespace, replicas=$replicas, image=$image)"
  render_manifest \
    "$namespace" "$ksa" "$server_sa" "$token_secret" "$replicas" "$image" "$spanner_uri" "$bucket" \
    | kubectl --context="$ctx" apply -f -

  step "Waiting for deployment/jj-cc-server rollout (up to 10 minutes on Autopilot cold start)"
  kubectl --context="$ctx" --namespace="$namespace" rollout status deployment/jj-cc-server \
    --timeout=10m
}

print_next_steps() {
  if [ "$replicas" -eq 0 ]; then
    cat <<STOPPED

jj-cc-server is scaled to 0 replicas in GKE cluster $PREFIX ($REGION).
Autopilot pod compute stops billing, while the GKE control plane and Spanner keep billing.
Start it again with: deploy/gcp/tofu/up.sh --project $PROJECT --prefix $PREFIX
Remove all costs:    deploy/gcp/tofu/down.sh --project $PROJECT --prefix $PREFIX
STOPPED
    return 0
  fi
  local cluster instance database bucket creds pf token
  cluster="$(tofu_run output -raw cluster_name)"
  instance="$(tofu_run output -raw spanner_instance)"
  database="$(tofu_run output -raw spanner_database)"
  bucket="$(tofu_run output -raw blob_bucket)"
  creds="$(tofu_run output -raw kube_credentials_command)"
  pf="$(tofu_run output -raw port_forward_command)"
  token="$(tofu_run output -raw token_command)"
  cat <<SUMMARY

jj-cc-server ($replicas replica(s)) runs in GKE Autopilot cluster $cluster ($REGION),
with Cloud Spanner $instance/$database and $bucket.

1. Forward localhost:8080 to the ClusterIP service, and leave it running:
     $pf
   (On another machine, configure kubectl first with: $creds)
2. In another terminal, point the jj client at it and run the smoke test:
     export SERVER=http://127.0.0.1:8080 JJ_CC_USE_DAEMON=0
     export JJ_CC_AUTH_TOKEN="\$($token)"
     cargo xtask smoke --server "\$SERVER" --jj-bin target/release/jj

deploy/gcp/tofu/README.md has the scenarios to try next. Later runs remember the region:
  Scale to zero:    deploy/gcp/tofu/up.sh --project $PROJECT --prefix $PREFIX --stop
  Remove the setup: deploy/gcp/tofu/down.sh --project $PROJECT --prefix $PREFIX
SUMMARY
}

# --- Helpers for the steps above ---

image_repository() { echo "$REGION-docker.pkg.dev/$PROJECT/$PREFIX"; }

# The newest image in an Artifact Registry package, pinned by digest, or "" if there is none.
newest_image() {
  gcloud artifacts docker images list "$1" --project="$PROJECT" \
    --sort-by=~UPDATE_TIME --limit=1 --format='value[separator="@"](package,version)'
}

# Renders k8s.yaml.tmpl to stdout using literal Bash string substitution (no sed delimiter hazards).
render_manifest() {
  local namespace="$1" ksa="$2" server_sa="$3" token_secret="$4"
  local count="$5" img="$6" spanner_uri="$7" bucket="$8"
  local content
  # Disable Bash 5.2+'s `&` back-reference expansion in parameter substitutions.
  shopt -u patsub_replacement 2>/dev/null || true
  content="$(<"$TOFU_DIR/k8s.yaml.tmpl")"
  content="${content//__K8S_NAMESPACE__/$namespace}"
  content="${content//__K8S_SERVICE_ACCOUNT__/$ksa}"
  content="${content//__SERVER_SERVICE_ACCOUNT__/$server_sa}"
  content="${content//__PROJECT__/$PROJECT}"
  content="${content//__AUTH_TOKEN_SECRET__/$token_secret}"
  content="${content//__REPLICAS__/$count}"
  content="${content//__IMAGE_URI__/$img}"
  content="${content//__SPANNER_DATABASE_URI__/$spanner_uri}"
  content="${content//__GCS_BUCKET__/$bucket}"
  printf '%s\n' "$content"
}

main "$@"
