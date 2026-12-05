# Try jj-commit-cloud on Google Cloud (GKE Autopilot)

## Summary

One command sets up a complete jj-commit-cloud server in your own Google Cloud project, and one removes it:

```bash
deploy/gcp/tofu/up.sh --project YOUR_PROJECT --yes
deploy/gcp/tofu/down.sh --project YOUR_PROJECT
```

The server, jj-cc-server, runs as a stateless Kubernetes `Deployment` (default 2 replicas) on a regional [GKE Autopilot](https://cloud.google.com/kubernetes-engine/docs/concepts/autopilot-overview) cluster with private nodes. Repository metadata (commits, trees, operations, views) lives in [Cloud Spanner](https://cloud.google.com/spanner) and file contents live in [Cloud Storage](https://cloud.google.com/storage). Pods authenticate to Spanner and Cloud Storage via Workload Identity, mount the bearer token from Secret Manager through GKE's managed Secret Manager CSI add-on (`secrets-store-gke.csi.k8s.io`), and serve behind a private `ClusterIP` service reached via `kubectl port-forward`.

This page covers the setup, a smoke test that checks it end to end, hands-on scenarios, and what the setup can and cannot do today. You pay for the resources while they exist ([Costs](#costs)).

## Before You Start

* A Google Cloud project with billing enabled, and an account that can create resources and grant IAM roles in it, such as a project Owner.
* Sufficient vCPU and IP quota in the region (default `europe-west3`; choose another with `--region` on the first run) for a regional GKE Autopilot cluster and its pods.
* On your machine:
  * the [gcloud CLI](https://cloud.google.com/sdk/docs/install), signed in twice: `gcloud auth login` for gcloud, and `gcloud auth application-default login` for OpenTofu;
  * `kubectl` and `gke-gcloud-auth-plugin` (`gcloud components install kubectl gke-gcloud-auth-plugin`);
  * [OpenTofu](https://opentofu.org/docs/intro/install/) 1.6 or later, or Terraform 1.5 or later;
  * a stable Rust toolchain from [rustup](https://rustup.rs) (this repository's [rust-toolchain.toml](../../../rust-toolchain.toml) selects it) and a C compiler (`sudo apt-get install build-essential` on Debian and Ubuntu);
  * bash 4.4 or later (macOS ships 3.2: `brew install bash`), `git` and `openssl`.

With [Nix](https://nixos.org/download/), one command gives a shell with all of the tools above:

```bash
nix develop ./deploy/gcp/tofu
```

Run every command on this page from the repository root.

## Build the jj Client

The client is jj with the `jj cc` commands added, plus jj-cc-daemon, an optional local cache. No prebuilt binaries are published, so build them; the first build takes several minutes.

```bash
cargo build --release -p cli -p jj-commit-cloud-daemon
export PATH="$PWD/target/release:$PATH"
```

`jj` now refers to this build in the current terminal. Your own jj settings (`user.name`, `user.email`) apply to it.

## Set Up the Server

```bash
deploy/gcp/tofu/up.sh --project YOUR_PROJECT --yes
```

The first run takes roughly 20 minutes: GKE Autopilot cluster creation (~6–10 minutes), building the server image with Cloud Build (~7–11 minutes), and Autopilot node auto-provisioning for the first pods (~2–4 minutes). `up.sh` does five things. Running it again changes only what differs, reuses the cluster and an image built earlier, and performs a rolling update when `--image`, `--rebuild`, or `--replicas` changes:

1. Enables the Service Usage, Resource Manager and Compute Engine APIs, and creates a versioned bucket `gs://YOUR_PROJECT-jj-cc-tofu-state` for the OpenTofu state, in the setup's region. Later runs read the region from this bucket, so they need only `--project` (and `--prefix`, if you set one).
2. Applies the OpenTofu code (table below), creating the VPC-native subnet, Spanner instance/database, buckets, Artifact Registry repository, service accounts/IAM bindings, Secret Manager secret, and regional GKE Autopilot cluster.
3. Creates the Spanner tables from [server/sql/spanner_schema.sql](../../../server/sql/spanner_schema.sql).
4. Generates the bearer token with `openssl rand -hex 32` and stores it in Secret Manager, readable by the server's Kubernetes ServiceAccount (via Workload Identity Federation and the GKE Secret Manager CSI add-on) and by everyone who has run `up.sh` for this setup. The token never enters OpenTofu state or Kubernetes etcd.
5. Builds the server image from this checkout with Cloud Build ([build-image.sh](build-image.sh)) unless an image is already deployed/built or `--image` names one, renders [k8s.yaml.tmpl](k8s.yaml.tmpl), applies it with `kubectl`, and waits for `kubectl rollout status`. `--image` takes only images in the setup's own repository (`REGION-docker.pkg.dev/YOUR_PROJECT/jj-cc`), the only one the cluster's node service account may pull from. `--rebuild` builds again; the repository keeps the 3 newest images.

| File | Contents |
| --- | --- |
| [apis.tf](apis.tf) | Google APIs the setup uses |
| [network.tf](network.tf) | VPC and VPC-native subnet with Private Google Access and Pod/Service secondary ranges |
| [spanner.tf](spanner.tf) | Spanner instance and database |
| [storage.tf](storage.tf) | Blob bucket, build bucket, image repository |
| [accounts.tf](accounts.tf) | Server, GKE node, and build service accounts, token secret, Workload Identity and IAM grants |
| [cluster.tf](cluster.tf) | Regional GKE Autopilot cluster with private nodes and managed Secret Manager CSI add-on |
| [k8s.yaml.tmpl](k8s.yaml.tmpl) | Kubernetes Namespace, ServiceAccount, SecretProviderClass, Deployment, and ClusterIP Service |

All names (including the Kubernetes namespace) start with `--prefix` (default `jj-cc`), so several setups can share a project. The commands on this page use the default names, such as cluster/namespace `jj-cc` and secret `jj-cc-auth-token`; `up.sh` prints the ones for your setup. `up.sh --help` lists the other options.

## Connect

`up.sh` already configures `kubectl` on the machine that ran it. Open a port-forward in one terminal and leave it running (`up.sh` prints the exact command for your project and region):

```bash
kubectl --context=gke_YOUR_PROJECT_europe-west3_jj-cc --namespace=jj-cc \
  port-forward service/jj-cc-server 8080:8080 --address=127.0.0.1
```

In a second terminal, give the client the server address and token:

```bash
export SERVER=http://127.0.0.1:8080
export JJ_CC_AUTH_TOKEN="$(gcloud secrets versions access latest --secret=jj-cc-auth-token --project=YOUR_PROJECT)"
export JJ_CC_USE_DAEMON=0
```

`JJ_CC_USE_DAEMON=0` connects jj directly to the server; [Share a Local Cache](#share-a-local-cache-between-two-clients) turns the cache on.

To let a teammate read the token, run `up.sh` once more with `--token-reader user:THEIR_EMAIL` (repeatable); earlier readers keep their access. To run `kubectl port-forward`, they also need permission to fetch cluster credentials (`roles/container.clusterViewer`) and Kubernetes RBAC for `pods/portforward` in the setup's namespace.

To replace the token, add a new Secret Manager version and trigger a rolling restart so pods mount the new version:

```bash
openssl rand -hex 32 | gcloud secrets versions add jj-cc-auth-token --project=YOUR_PROJECT --data-file=-
kubectl --context=gke_YOUR_PROJECT_europe-west3_jj-cc --namespace=jj-cc \
  rollout restart deployment/jj-cc-server
```

## Check That It Works: the Smoke Test

```bash
cargo xtask smoke --server "$SERVER" --jj-bin target/release/jj
```

The smoke test creates a new repository on the server and runs six steps against it, printing one line per step and `Smoke verification PASSED` at the end:

1. Creates the repository and a workspace.
2. Commits a first version of a small project.
3. Commits a second version that adds a 4.5 MiB file, which is streamed to Cloud Storage.
4. Clones the repository into a second workspace and checks the files on disk.
5. Checks out the first version, then the second, and resolves an operation by a short id prefix.
6. Exports the repository to Git, imports it again, and checks that commit ids and trees match exactly.

It leaves the repository on the server. Without `--jj-bin`, it builds a debug `jj` first.

## Try It

These scenarios assume the two terminals from [Connect](#connect).

### Share a Repository Between Two Workspaces

```bash
jj cc init --server "$SERVER" --create --repo-id hello-repo ~/cc/ws1
cd ~/cc/ws1
echo 'hello commit cloud' > README.txt
jj describe -m "add greeting"
jj new
jj cc clone --server "$SERVER" hello-repo ~/cc/ws2
cd ~/cc/ws2
jj log
jj cc workspace list
```

The second workspace sees the first one's commit without any copy or push. Each workspace is a normal jj working copy: `jj status`, `jj diff`, `jj rebase`, `jj op log` and `jj undo` behave as usual. A commit made in either workspace appears in the other on its next jj command.

### Import a Git Repository and Export It Back

```bash
git clone https://github.com/jj-vcs/jj.git ~/cc/jj-source
jj cc import-git --git-dir ~/cc/jj-source --server "$SERVER" --repo-id jj-main --create
jj cc clone --server "$SERVER" jj-main ~/cc/jj-ws
jj -R ~/cc/jj-ws log -r 'main | main-'
```

Every local branch becomes a bookmark, commit ids stay the Git SHA-1s, and change ids are derived from them, so importing the same repository twice gives the same ids. Symlinks are kept, and submodules are kept as Git submodule entries. Note that `import-git` and `export-git` send one object per request and can take tens of minutes on large repos; if `kubectl port-forward` drops mid-run, restart it (for long-lived team use, front the `Service` with a TLS-terminating GKE Gateway or Ingress).

To get a Git repository back:

```bash
jj cc export-git --server "$SERVER" --repo-id jj-main --git-dir ~/cc/jj-export --bare
git -C ~/cc/jj-export log --oneline -3 main
```

### Share a Local Cache Between Two Clients

jj-cc-daemon keeps the immutable objects it has fetched (commits, trees, files) in memory and on disk, and passes every write straight to the server. Two clients on one machine share it:

```bash
export JJ_CC_USE_DAEMON=1
jj cc daemon start --upstream "$SERVER"
jj cc clone --server "$SERVER" jj-main ~/cc/client-a      # objects come from the server
jj cc daemon status                                      # mostly misses
jj cc clone --server "$SERVER" jj-main ~/cc/client-b      # objects come from the cache
jj cc daemon status                                      # hits for the second clone
jj cc daemon stop
export JJ_CC_USE_DAEMON=0
```

The daemon listens on a Unix socket under `$XDG_RUNTIME_DIR`; if that path is longer than about 100 characters the daemon cannot start and jj connects to the server directly.

### See Where the Data Lives

```bash
gcloud spanner databases execute-sql commit-cloud --instance=jj-cc --project=YOUR_PROJECT \
  --sql='SELECT COUNT(*) AS files, SUM(ContentSize) AS bytes FROM Blobs'
gcloud storage ls gs://YOUR_PROJECT-jj-cc-blobs/blobs/ | head
```

Spanner has one row per distinct file content, with its size and location; the bytes are objects in the bucket, named `blobs/<first 2 hex>/<next 2 hex>/<Git blob id>`. The only file content kept in Spanner is the empty file.

## What Works Today, and Its Limits

The setup runs jj-commit-cloud as it is on `main`; the [project status](../../../README.md#project-status) applies.

Works:

* **Shared repositories:** any number of workspaces, on any machines with cluster access, work on one repository with ordinary jj commands, with no `.git` or `.jj` history on disk.
* **Concurrent writers:** two clients that commit at the same time both succeed; the server keeps both operation heads and merges them. `cargo test -p cli --test test_two_writer_race` shows this on a local server.
* **Rolling updates & health checks:** Kubernetes monitors `jj-cc-server` with native gRPC readiness/liveness probes and rolls out new images without recreating the cluster.
* **Git in and out:** import keeps Git commit ids, branches, symlinks and submodule entries; export recreates the Git repository.
* **Local cache:** jj-cc-daemon serves repeated reads from memory and disk.

Limits:

* **No virtual file system yet:** every workspace is a full checkout. On-demand checkouts are the work of the companion project [jj-vfs](https://github.com/jj-vcs/jj-vfs).
* **One token for everyone:** anyone with the bearer token can read and write every repository on the server. (The server also supports OIDC JWT and Kubernetes `TokenReview` auth; see [deploy/k8s/gcp/gke-substrate.yaml](../../k8s/gcp/gke-substrate.yaml).)
* **Plaintext gRPC behind `kubectl port-forward`:** `kubectl port-forward` encrypts traffic through the GKE API server, and pins the forwarded stream to a single pod; the server itself serves no TLS. For multi-replica L7 gRPC load balancing without port-forwarding, add a TLS-terminating GKE Gateway or Ingress.
* **Slow bulk transfer:** import and export send one object per request, and a second import uploads everything again.
* **Git tags are not imported.**
* **One region, files up to 512 MiB each.**
* **No upgrade path:** the wire protocol and schema can change between versions without a migration; start a new setup for a new version.

## Costs

These parts bill while they exist: the Spanner instance (100 processing units, by the hour), the GKE Autopilot cluster management fee (after a billing account's single free cluster), Autopilot pod compute (`500m` CPU / `512Mi` RAM / `2560Mi` ephemeral storage per replica), stored objects, and Cloud Build minutes for each image build. Check current prices for your region with the [Google Cloud pricing calculator](https://cloud.google.com/products/calculator).

* **Scale pods to zero:** `deploy/gcp/tofu/up.sh --project YOUR_PROJECT --stop`, and scale back up with `up.sh`. Autopilot pod compute stops billing, while the GKE control plane (if past the free-tier cluster) and Spanner keep billing.
* **Stop all costs:** `deploy/gcp/tofu/down.sh --project YOUR_PROJECT`. It deletes the GKE Autopilot cluster, the Spanner database, and the blob bucket with their data, after you type the prefix to confirm. It also works after an `up.sh` run that failed partway, and does not require `kubectl`. The enabled APIs and the state bucket stay; `down.sh` prints how to delete the bucket, which holds only the OpenTofu state.

While the setup exists, the database has drop protection (gcloud, the console and OpenTofu all refuse to delete it), the blob bucket cannot be deleted with objects in it, and deleted objects stay recoverable for 7 days. `down.sh` turns these off before it deletes, so nothing stays billed afterwards.

## Relation to cargo xtask up gke

`cargo xtask up gke` ([docs/google-cloud.md](../../../docs/google-cloud.md)) deploys the same server shape on GKE Autopilot. The two stay side by side:

| | `up.sh` (OpenTofu) | `cargo xtask up gke` |
| --- | --- | --- |
| **Needs** | gcloud, OpenTofu, kubectl, gke-gcloud-auth-plugin | gcloud, Rust toolchain, kubectl, gke-gcloud-auth-plugin |
| **Re-running** | Applies only infrastructure diffs, reuses built images, rolls out Deployment updates in place | Checks each resource before creating it |
| **Network** | Its own VPC-native subnet with private nodes | The project's `default` VPC |
| **Secret delivery** | Secret Manager + managed GKE CSI add-on (`secrets-store-gke.csi.k8s.io`), never in etcd or state | Generated Kubernetes `Secret` (`jj-cc-server-auth`) |
| **Image build & pull** | Dedicated build SA, build bucket (`e2-highcpu-8`), and dedicated GKE node SA | Project's default Cloud Build and node service accounts |
| **Extras** | `--replicas`, `--stop`, `--token-reader` | Opens `kubectl port-forward` automatically, records state for `cargo xtask smoke` and `cargo xtask down` |
| **Other targets** | GKE Autopilot only | Also Cloud Run and Compute Engine |

xtask stays the developer tool for every target, including local Kubernetes (`kind` / `podman kube play`), Cloud Run, and multi-region setups this directory does not cover.
