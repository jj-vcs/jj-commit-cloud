# Try jj-commit-cloud on Google Cloud

## Summary

One command sets up a complete jj-commit-cloud server in your own Google Cloud project, and one removes it:

```bash
deploy/gcp/tofu/up.sh --project YOUR_PROJECT --yes
deploy/gcp/tofu/down.sh --project YOUR_PROJECT
```

The server, jj-cc-server, runs on a Compute Engine VM with no public IP. Repository metadata (commits, trees, operations, views) lives in [Cloud Spanner](https://cloud.google.com/spanner) and file contents live in [Cloud Storage](https://cloud.google.com/storage). You reach the server through an Identity-Aware Proxy (IAP) tunnel with a bearer token, using a jj client you build from this repository.

This page covers the setup, a smoke test that checks it end to end, hands-on scenarios, and what the setup can and cannot do today. You pay for the resources while they exist ([Costs](#costs)).

## Before You Start

* A Google Cloud project with billing enabled, and an account that can create resources and grant IAM roles in it, such as a project Owner.
* A free quota of 2 vCPUs in the region (default `europe-west3`; choose another with `--region` on the first run).
* On your machine:
  * the [gcloud CLI](https://cloud.google.com/sdk/docs/install), signed in twice: `gcloud auth login` for gcloud, and `gcloud auth application-default login` for OpenTofu;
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

The first run takes 10 to 15 minutes, most of it building the server image (7 to 11 minutes in test runs). `up.sh` does six things. Running it again changes only what differs, reuses an image built earlier, and restarts the VM if its server is not running:

1. Enables the Service Usage, Resource Manager and Compute Engine APIs, and creates a versioned bucket `gs://YOUR_PROJECT-jj-cc-tofu-state` for the OpenTofu state, in the setup's region. Later runs read the region from this bucket, so they need only `--project` (and `--prefix`, if you set one).
2. Applies the OpenTofu code (table below). The VM goes in the first zone of the region that is up, unless `--zone` names one.
3. Creates the Spanner tables from [server/sql/spanner_schema.sql](../../../server/sql/spanner_schema.sql).
4. Generates the bearer token with `openssl rand -hex 32` and stores it in Secret Manager, readable by the server and by everyone who has run `up.sh` for this setup. The token never enters OpenTofu state.
5. Builds the server image from this checkout with Cloud Build ([build-image.sh](build-image.sh)), unless an image is deployed or built already, or `--image` names one. `--image` takes only images in the setup's own repository (`REGION-docker.pkg.dev/YOUR_PROJECT/jj-cc`), the only one the server may pull from. `--rebuild` builds again; the repository keeps the 3 newest images.
6. Creates the VM with that image and waits until its startup script reports that the server is running.

| File | Contents |
| --- | --- |
| [apis.tf](apis.tf) | Google APIs the setup uses |
| [network.tf](network.tf) | VPC, subnet with Private Google Access, IAP-only firewall rule |
| [spanner.tf](spanner.tf) | Spanner instance and database |
| [storage.tf](storage.tf) | Blob bucket, build bucket, image repository |
| [accounts.tf](accounts.tf) | Server and build service accounts, token secret, every IAM grant |
| [server.tf](server.tf) | The VM and its [startup script](startup.sh.tftpl) |

All names start with `--prefix` (default `jj-cc`), so several setups can share a project. The commands on this page use the default names, such as `jj-cc-server` and `jj-cc-auth-token`; `up.sh` prints the ones for your setup. `up.sh --help` lists the other options.

## Connect

Open the tunnel in one terminal and leave it running (`up.sh` prints this command with your zone):

```bash
gcloud compute start-iap-tunnel jj-cc-server 8080 --local-host-port=127.0.0.1:8080 \
  --zone=europe-west3-a --project=YOUR_PROJECT
```

In a second terminal, give the client the server address and token:

```bash
export SERVER=http://127.0.0.1:8080
export JJ_CC_AUTH_TOKEN="$(gcloud secrets versions access latest --secret=jj-cc-auth-token --project=YOUR_PROJECT)"
export JJ_CC_USE_DAEMON=0
```

`JJ_CC_USE_DAEMON=0` connects jj directly to the server; [Share a Local Cache](#share-a-local-cache-between-two-clients) turns the cache on.

To let a teammate read the token, run `up.sh` once more with `--token-reader user:THEIR_EMAIL` (repeatable); earlier readers keep their access. To open the tunnel they also need, in the project, the IAP-secured Tunnel User role and permission to view the VM (such as Compute Viewer).

To replace the token, add a new version and restart the VM, which reads the token when it boots:

```bash
openssl rand -hex 32 | gcloud secrets versions add jj-cc-auth-token --project=YOUR_PROJECT --data-file=-
gcloud compute instances reset jj-cc-server --zone=ZONE --project=YOUR_PROJECT
```

## Check That It Works: the Smoke Test

```bash
cargo xtask smoke --server "$SERVER" --jj-bin target/release/jj
```

The smoke test creates a new repository on the server and runs six steps against it, printing one line per step and `Smoke verification PASSED` at the end (about 30 seconds through the tunnel in a test run):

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

Every local branch becomes a bookmark, commit ids stay the Git SHA-1s, and change ids are derived from them, so importing the same repository twice gives the same ids. Symlinks are kept, and submodules are kept as Git submodule entries. For jj's own repository (about 12,400 commits) the import took 33 minutes with the client on a VM in the same region as the server, in a separate test. Expect it to take longer through the tunnel: the importer uploads one object per request.

To get a Git repository back:

```bash
jj cc export-git --server "$SERVER" --repo-id jj-main --git-dir ~/cc/jj-export --bare
git -C ~/cc/jj-export log --oneline -3 main
```

The export reads one object per request as well: for the same repository it took about 1.5 hours in the same test.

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

For jj's repository, the first clone took about 60 seconds through the tunnel and the second about 5 seconds. The daemon listens on a Unix socket under `$XDG_RUNTIME_DIR`; if that path is longer than about 100 characters the daemon cannot start and jj connects to the server directly.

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

* **Shared repositories:** any number of workspaces, on any machines that can open the tunnel, work on one repository with ordinary jj commands, with no `.git` or `.jj` history on disk.
* **Concurrent writers:** two clients that commit at the same time both succeed; the server keeps both operation heads and merges them. `cargo test -p cli --test test_two_writer_race` shows this on a local server.
* **Git in and out:** import keeps Git commit ids, branches, symlinks and submodule entries; export recreates the Git repository.
* **Local cache:** jj-cc-daemon serves repeated reads from memory and disk.

Limits:

* **No virtual file system yet:** every workspace is a full checkout. On-demand checkouts are the work of the companion project [jj-vfs](https://github.com/jj-vcs/jj-vfs).
* **One token for everyone:** anyone with the bearer token can read and write every repository on the server.
* **Plaintext gRPC behind IAP:** the IAP tunnel encrypts traffic; the server itself serves no TLS, so keep port 8080 closed to the internet (the firewall rule does).
* **Slow bulk transfer:** import and export send one object per request, and a second import uploads everything again.
* **Git tags are not imported.**
* **One region, files up to 512 MiB each.**
* **No upgrade path:** the wire protocol and schema can change between versions without a migration; start a new setup for a new version.

## Costs

These parts bill while they exist: the Spanner instance (100 processing units, by the hour), the VM (`e2-standard-2`, by the hour while running) and its 20 GB disk, stored objects, and Cloud Build minutes for each image build. Check current prices for your region with the [Google Cloud pricing calculator](https://cloud.google.com/products/calculator).

* **Stop the VM:** `deploy/gcp/tofu/up.sh --project YOUR_PROJECT --stop`, and start it again with `up.sh`. Spanner keeps billing.
* **Stop all costs:** `deploy/gcp/tofu/down.sh --project YOUR_PROJECT`. It deletes the Spanner database and the blob bucket with their data, after you type the prefix to confirm. It also works after an `up.sh` run that failed partway. The enabled APIs and the state bucket stay; `down.sh` prints how to delete the bucket, which holds only the OpenTofu state.

While the setup exists, the database has drop protection (gcloud, the console and OpenTofu all refuse to delete it), the blob bucket cannot be deleted with objects in it, and deleted objects stay recoverable for 7 days. `down.sh` turns these off before it deletes, so nothing stays billed afterwards.

## Relation to cargo xtask up gce

`cargo xtask up gce` ([docs/google-cloud.md](../../../docs/google-cloud.md)) deploys the same server shape: Container-Optimized OS, Spanner, Cloud Storage, token in Secret Manager, IAP tunnel. The two stay side by side:

| | `up.sh` (OpenTofu) | `cargo xtask up gce` |
| --- | --- | --- |
| **Needs** | gcloud, OpenTofu | gcloud, Rust toolchain |
| **Re-running** | Applies only the differences, reuses a built image, restarts a VM whose server is not running | Checks each resource before creating it |
| **Network** | Its own VPC | The project's `default` VPC |
| **Image build** | Its own build account and bucket, `e2-highcpu-8` | The project's default Cloud Build account, which needs manual grants |
| **Extras** | None | Second region (`--peer-region`), public IP (`--gce-public-ip`), opens the tunnel, records state for `cargo xtask smoke` and `cargo xtask down` |
| **Other targets** | Compute Engine only | Also Cloud Run and GKE |

xtask stays the developer tool for every target, including the multi-region and public-IP setups this directory does not cover. This directory is the shortest path to a working server in your own project.
