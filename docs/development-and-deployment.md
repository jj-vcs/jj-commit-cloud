# Developer and Deployment Guide

## Summary

JJ Server builds as a Cargo workspace producing four binaries: jj-server (the remote gRPC storage service), a custom [jj](https://github.com/jj-vcs/jj) CLI with `jj server` subcommands, jj-server-daemon (an optional per-user two-tier caching proxy), and a cross-platform `cargo xtask` workflow driver. Contributors build and test on the host with `cargo`, run containerized stacks via [compose.yaml](../compose.yaml) or [deploy/k8s/](../deploy/k8s/), or deploy single-region and multi-region stacks to Google Cloud, then verify checkouts with `cargo xtask smoke`.

For the conceptual architecture and domain schemas, read [System Design](design.md) and [Data Model](data-model.md) first.

## Workspace Crate Layout

<!--
Diagram styling and update instructions:
- Mermaid flowchart TD with rounded nodes, curvy basis arrows, and Light/Dark-adaptive translucent fills (no theme override): subtle blue (#4C7BD90F / #4C7BD9) for client and daemon crates, medium blue (#4C7BD924 / #4C7BD9) for shared jj-server-common stubs, solid indigo (#4051B5 / #6C7EE1) for jj-server, soft violet (#8E6CC424 / #8E6CC4) for xtask and testutils tooling, and #4C7BD9 arrows.
- To update: edit the node or edge declarations below and preview the rendered Mermaid block in Markdown.
-->
```mermaid
%%{init: {"themeVariables": {"fontSize": "13px"}, "flowchart": {"curve": "basis", "nodeSpacing": 20, "rankSpacing": 34, "padding": 10}}}%%
flowchart TD
    classDef client fill:#4C7BD90F,stroke:#4C7BD9,stroke-width:1.5px,rx:10,ry:10;
    classDef core fill:#4C7BD924,stroke:#4C7BD9,stroke-width:1.5px,rx:10,ry:10;
    classDef server fill:#4051B5,stroke:#6C7EE1,stroke-width:1.5px,color:#FFFFFF,rx:10,ry:10;
    classDef tooling fill:#8E6CC424,stroke:#8E6CC4,stroke-width:1.5px,rx:10,ry:10;

    Cli("cli<br/>Custom jj Binary &<br/>jj server Commands"):::client
    Lib("lib (jj-server-lib)<br/>Pluggable jj_lib<br/>Storage Traits"):::client
    Daemon("daemon<br/>jj-server-daemon Local<br/>L1/L2 Cache"):::client
    Common("common (jj-server-common)<br/>Protobuf Stubs &<br/>Hash Constants"):::core
    Server("server<br/>jj-server &<br/>Storage Engines"):::server
    Xtask("xtask & testutils<br/>Orchestration, Smoke<br/>& Test Harnesses"):::tooling

    Cli --> Lib
    Lib --> Common
    Daemon --> Common
    Server --> Lib
    Server --> Common
    Xtask --> Server
    Xtask --> Daemon
    Xtask --> Cli

    linkStyle default stroke:#4C7BD9,stroke-width:1.5px
```

Workspace members declared in [Cargo.toml](../Cargo.toml):

* **Protocol Definitions ([common](../common/)):** Compiles [common/proto/backend.proto](../common/proto/backend.proto), [common/proto/op_store.proto](../common/proto/op_store.proto), and [common/proto/workspace.proto](../common/proto/workspace.proto) into `tonic` client and server stubs and exports digest-length and virtual-root constants.
* **Client Storage Adapters ([lib](../lib/)):** Implements `jj_lib`'s `Backend`, `OpStore`, `OpHeadsStore`, `IndexStore`, and `WorkingCopy` traits, plus Git import and export, over gRPC.
* **JJ Server ([server](../server/)):** Hosts the jj-server gRPC service, canonical object hashing, server-side operation-head reconciliation, and pluggable storage adapters.
* **Local Caching Proxy Daemon ([daemon](../daemon/)):** Builds jj-server-daemon, which caches immutable objects across an L1 memory LRU and an L2 local disk cache, or runs in RAM-only L1 mode with `--disable-disk-cache` (`JJ_SERVER_DISABLE_DISK_CACHE`) for restricted tenants (zero disk cache directory creation or writes). `BackendService` objects (`Commit`, `Tree`, `Symlink`, `File`) are partitioned by `(server, project_id)` and `OpStoreService` objects (`View`, `Operation`) by `(server, repo_id)`, isolated per caller (see [Architecture](design.md#local-caching-daemon)).
* **Custom CLI Binary ([cli](../cli/)):** Embeds `jj_cli` registered with the JJ Server backend factories and the `jj server` command family.
* **Test Harness ([testutils](../testutils/)):** Compiles jj-server and jj-server-daemon during `cargo test` and manages ephemeral test servers and emulators.
* **Workflow Driver ([xtask](../xtask/)):** Implements `cargo xtask build`, `up`, `status`, `smoke`, `bench`, and `down` in Rust across Linux, macOS, and Windows without requiring `make` or Bash scripts.

## Building and Running Tests

[rust-toolchain.toml](../rust-toolchain.toml) sets `channel = "stable"`, with `jj-lib` 0.48 requiring MSRV `1.97.1`. The `common` crate compiles under Rust edition 2021, while the other workspace crates use edition 2024. [.cargo/config.toml](../.cargo/config.toml) registers the `cargo xtask` alias and Windows stack-size flags. [common/build.rs](../common/build.rs) falls back to a vendored `protoc` when none is installed on the host, and the multi-target [Dockerfile](../Dockerfile) builds server, CLI, and binary-export images.

```bash
# Host workspace build and full automated test suite:
cargo build --workspace
cargo test --workspace

# Containerized build via Docker or Podman:
cargo xtask build --container --export-bin
```

### Protobuf Service Contracts

Editing [common/proto/backend.proto](../common/proto/backend.proto), [common/proto/op_store.proto](../common/proto/op_store.proto), and [common/proto/workspace.proto](../common/proto/workspace.proto) triggers automatic stub regeneration in [common/src/lib.rs](../common/src/lib.rs) during `cargo build`. All mutations follow bottom-up referential order so readers never encounter dangling object IDs:

<!--
Diagram styling and update instructions:
- Mermaid flowchart TD with rounded nodes, curvy basis arrows, and Light/Dark-adaptive translucent fills (no theme override): subtle blue (#4C7BD90F / #4C7BD9) for bottom-up object writes, warm amber (#E07A3824 / #D9732B) for repository views and operations, solid indigo (#4051B5 / #6C7EE1) for the final OpHeads publication step, and #4C7BD9 arrows.
- To update: edit the node or edge declarations below and preview the rendered Mermaid block in Markdown.
-->
```mermaid
%%{init: {"themeVariables": {"fontSize": "13px"}, "flowchart": {"curve": "basis", "nodeSpacing": 20, "rankSpacing": 30, "padding": 10}}}%%
flowchart TD
    classDef step fill:#4C7BD90F,stroke:#4C7BD9,stroke-width:1.5px,rx:10,ry:10;
    classDef oplog fill:#E07A3824,stroke:#D9732B,stroke-width:1.5px,rx:10,ry:10;
    classDef publish fill:#4051B5,stroke:#6C7EE1,stroke-width:1.5px,color:#FFFFFF,rx:10,ry:10;

    Leaf("1. Files & Symlinks"):::step
    Tree("2. Directory Trees"):::step
    Commit("3. Commits"):::step
    ViewOp("4. Views & Operations"):::oplog
    Heads("5. Active OpHeads"):::publish

    Leaf --> Tree --> Commit --> ViewOp --> Heads

    linkStyle default stroke:#4C7BD9,stroke-width:1.5px
```

## Extending Storage Backends

Graph metadata and raw file byte streams have distinct consistency and scaling requirements. [server/src/store/mod.rs](../server/src/store/mod.rs) isolates them behind two async traits coordinated by `CompositeStore`:

* **Metadata Backend (`MetadataStore`):** Persists repository registration, commits, directory trees, symlinks, views, operations, atomic `update_op_heads` and `compare_and_swap_op_heads` transitions, bounded repository-scoped change-prefix walks (`ResolveChangePrefix`, with no project-wide change-ID index), and `(project_id, blob_id)` reachability records.
* **Blob Backend (`BlobStore`):** Writes and reads content-addressed file bytes (`put_blob`, `get_blob`, and byte-ranged `get_blob_range_with_record`), deduplicating identical file payloads while preserving read isolation.
* **Write-Before-Publish Coordination (`CompositeStore`):** Uploads file bytes to `BlobStore` before publishing metadata records and verifies child blobs, symlinks, subtrees, parent commits, views, and operations before accepting parent writes, mapping typed `StoreError` variants to gRPC status codes.

## Launching Topologies With `cargo xtask` and Compose

`cargo xtask up [mode]` (defaulting to `sqlite`) records the active topology, ownership metadata, and endpoint URLs in `.jj-server/state.json` for the `default` slot or `.jj-server/<name>.json` for named `--env <name>` slots (`state` is reserved). `cargo xtask status`, `cargo xtask smoke`, `cargo xtask bench`, and `cargo xtask down` read that state file without extra flags:

<!--
Diagram styling and update instructions:
- Mermaid flowchart TD with rounded nodes, curvy basis arrows, storage cylinder, and Light/Dark-adaptive translucent fills (no theme override): solid indigo (#4051B5 / #6C7EE1) for cargo xtask, medium-blue cylinder (#4C7BD924 / #4C7BD9) for active stack state, subtle blue (#4C7BD90F / #4C7BD9) for deployment targets, and #4C7BD9 arrows.
- To update: edit the node or edge declarations below and preview the rendered Mermaid block in Markdown.
-->
```mermaid
%%{init: {"themeVariables": {"fontSize": "13px"}, "flowchart": {"curve": "basis", "nodeSpacing": 20, "rankSpacing": 34, "padding": 10}}}%%
flowchart TD
    classDef runner fill:#4051B5,stroke:#6C7EE1,stroke-width:1.5px,color:#FFFFFF,rx:10,ry:10;
    classDef state fill:#4C7BD924,stroke:#4C7BD9,stroke-width:1.5px;
    classDef target fill:#4C7BD90F,stroke:#4C7BD9,stroke-width:1.5px,rx:10,ry:10;

    Xtask("cargo xtask<br/>up / status /<br/>smoke / down"):::runner
    State[("Active Stack State<br/>.jj-server/state.json or<br/>.jj-server/&lt;env&gt;.json")]:::state
    Local("Local Containers<br/>Docker / Podman / Native"):::target
    K8s("Local Kubernetes<br/>kind / podman kube play"):::target
    Cloud("Google Cloud<br/>Run / GCE / GKE"):::target

    Xtask --> State
    State --> Local
    State --> K8s
    State ---> Cloud

    linkStyle default stroke:#4C7BD9,stroke-width:1.5px
```

| Mode | Backing Storage | Runtime | Launch Command |
| :--- | :--- | :--- | :--- |
| `memory` | In-memory metadata and blobs | Docker / Podman (or `--driver=native`) | `cargo xtask up memory` |
| `sqlite` (default) | SQLite `WAL` + local disk blob store | Docker / Podman (or `--driver=native`) | `cargo xtask up` or `cargo xtask up sqlite` |
| `postgres` | PostgreSQL 17 + MinIO (S3-compatible) + `/statz` on `:50052` | Docker / Podman (or `--driver=native` with `POSTGRES_URL`) | `cargo xtask up postgres` |
| `spanner` | Cloud Spanner Emulator + `fake-gcs-server` (or local disk with `--driver=native`) | Docker / Podman (or `--driver=native` with local Spanner emulator) | `cargo xtask up spanner` |
| `multiregion` | Shared Spanner Emulator + two regional buckets (`:8081` US, `:8082` EU) | Docker / Podman (`fake-gcs-server`) or `--driver=native` (local Spanner emulator + peer dirs) | `cargo xtask up multiregion` |
| `k8s` | Alias for `k8s-spanner` | `kind` + `kubectl` port-forward or `podman kube play` | `cargo xtask up k8s` |
| `k8s-memory` | In-memory server pod (`ClusterIP`) | `kind` + `kubectl` port-forward or `podman kube play` | `cargo xtask up k8s-memory` |
| `k8s-sqlite` | SQLite server pod with `PersistentVolumeClaim` (`ClusterIP`) | `kind` + `kubectl` port-forward or `podman kube play` | `cargo xtask up k8s-sqlite` |
| `k8s-postgres` | PostgreSQL 17 + MinIO + server pod (`ClusterIP`, `:8080` + `:50052`) | `kind` + `kubectl` port-forward or `podman kube play` | `cargo xtask up k8s-postgres` |
| `k8s-spanner` | Spanner Emulator + `fake-gcs-server` + server pod (`ClusterIP`) | `kind` + `kubectl` port-forward or `podman kube play` | `cargo xtask up k8s-spanner` |
| `k8s-multiregion` | Two-region server pod (`:8081` US, `:8082` EU, `ClusterIP`) | `kind` + `kubectl` port-forward or `podman kube play` | `cargo xtask up k8s-multiregion` |
| `cloud-run` | Managed Cloud Spanner + Cloud Storage | Serverless Cloud Run (HTTP/2 + IAM, optional `--peer-region`) | `cargo xtask up cloud-run --project <ID>` |
| `gce` | Managed Cloud Spanner + Cloud Storage | Compute Engine VM + bearer token + IAP TCP tunnel (optional `--peer-region`) | `cargo xtask up gce --project <ID>` |
| `gke` | Managed Cloud Spanner + Cloud Storage | GKE Autopilot + Workload Identity + bearer Secret + `kubectl port-forward` | `cargo xtask up gke --project <ID>` |

On machines without a local Rust toolchain (or when running container engines without `cargo xtask`), the [Dockerfile](../Dockerfile), [compose.yaml](../compose.yaml), and [deploy/k8s/](../deploy/k8s/) manifests run standalone with `docker` or `podman`:

```bash
# Standalone Docker or Podman containers (no Compose plugin required):
CONTAINER=docker   # or: CONTAINER=podman
$CONTAINER build --target server -t jj-server:local .
$CONTAINER build --target cli -t jj-server-cli:local .
$CONTAINER network create jj-server-net
$CONTAINER run -d --name jj-server --network jj-server-net -p 127.0.0.1:8080:8080 \
  -e JJ_SERVER_ALLOW_UNAUTHENTICATED=true \
  -e STORE_TYPE=sqlite -e BLOB_STORE=local -e SQLITE_PATH=/data/jj_server.db -e BLOB_PATH=/data/blobs jj-server:local
$CONTAINER run --rm --network jj-server-net --entrypoint xtask jj-server-cli:local \
  smoke --jj-bin /usr/local/bin/jj --server http://jj-server:8080
$CONTAINER rm -f jj-server && $CONTAINER network rm jj-server-net

# Docker Compose (requires the `docker compose` plugin):
docker compose --profile postgres up -d --build
# Or: docker compose --profile spanner up -d --build
docker compose --profile smoke run --rm smoke
docker compose down -v

# Local Kubernetes via Podman (`podman kube play`, no Compose plugin or `kind` required):
# For PostgreSQL under Podman, prefer `cargo xtask up k8s-postgres --k8s-provider podman-kube`
# so xtask waits for Postgres initdb and restarts jj-server if it exits on cold start.
podman kube play deploy/k8s/spanner.yaml
podman kube down deploy/k8s/spanner.yaml
```

### Concurrent Operation-Head Reconciliation Flow

When two workspaces mutate the same remote repository in parallel, jj-server retains both sibling operation heads and reconciles them on the next load via pinned-snapshot compare-and-swap (`ServerOpHeadsStore::with_expected_heads_for_project` backed by `compare_and_swap_op_heads_for_project`), falling back to `client_resolution_required` when cross-branch commit rewrites require client-side descendant rebasing:

<!--
Diagram styling and update instructions:
- Mermaid sequenceDiagram styled with the Light/Dark-safe jj base theme: solid indigo actor cards (#4051B5 / #6C7EE1, white text), deep navy note cards (#223052 / #4C7BD9, #EDF2FA text) that mask lifelines, matching par/alt label boxes, and #4C7BD9 lifelines, arrows, and message text that read on light and dark pages. Keep participant labels and messages compact with <br/> breaks so the diagram fits standard page width. Never use semicolons inside Note lines.
- To update: edit the sequence steps below and preview the rendered Mermaid block in Markdown.
-->
```mermaid
%%{init: {"theme": "base", "themeVariables": {"fontSize": "12px", "primaryColor": "#223052", "primaryBorderColor": "#4C7BD9", "primaryTextColor": "#EDF2FA", "lineColor": "#4C7BD9", "actorBkg": "#4051B5", "actorBorder": "#6C7EE1", "actorTextColor": "#FFFFFF", "actorLineColor": "#4C7BD9", "signalColor": "#4C7BD9", "signalTextColor": "#4C7BD9", "labelBoxBkgColor": "#223052", "labelBoxBorderColor": "#4C7BD9", "labelTextColor": "#EDF2FA", "loopTextColor": "#4C7BD9", "noteBkgColor": "#223052", "noteBorderColor": "#4C7BD9", "noteTextColor": "#EDF2FA", "activationBkgColor": "#223052", "activationBorderColor": "#4C7BD9", "sequenceNumberColor": "#FFFFFF"}, "sequence": {"actorMargin": 16, "width": 120, "height": 42, "boxMargin": 14, "boxTextMargin": 8, "messageMargin": 38, "diagramMarginX": 8, "diagramMarginY": 8}}}%%
sequenceDiagram
    autonumber
    participant WsA as Workspace A<br/>(default)
    participant Server as jj-server<br/>(OpStoreService)
    participant WsB as Workspace B<br/>(ws-clone)

    WsA->>Server: RegisterRepository + UpdateOpHeads<br/>(Heads = [Op1])
    WsB->>Server: ReconcileOpHeads + ReadOperation(Op1)<br/>(jj server clone)
    par Concurrent Lock-Free Mutations
        WsA->>Server: WriteCommit + UpdateOpHeads<br/>([Op1] -> [Op2a])
    and
        WsB->>Server: WriteCommit + UpdateOpHeads<br/>([Op1] -> [Op2b])
    end
    Note over Server: Retains sibling heads<br/>[Op2a, Op2b]
    WsB->>Server: ReconcileOpHeads(repo_id)
    alt Clean 3-way view merge
        Note over Server: ServerOpHeadsStore::with_expected_heads_for_project<br/>CAS compare_and_swap_op_heads_for_project<br/>([Op2a, Op2b] -> [Op3])
        Server-->>WsB: Merged head Op3
    else Cross-branch rewrite needs rebase
        Server-->>WsB: client_resolution_required<br/>([Op2a, Op2b])
        Note over WsB: Client resolves & rebases<br/>descendant commits
    end
```

## End-to-End Client Walkthrough

Start a local server, author revisions across two workspaces, exercise Git round-tripping, and test both the per-user caching daemon and the isolated multi-agent benchmark:

```bash
# Start a local JJ Server stack:
cargo xtask up sqlite

# Create a remote repository and author two revisions in Workspace 1:
cargo run -p cli -- server init --server http://127.0.0.1:8080 --create /tmp/ws1
printf 'pub const VERSION: &str = "v1";\n' > /tmp/ws1/lib.rs
cargo run -p cli -- -R /tmp/ws1 describe -m "release v1"
V1=$(cargo run -p cli -- -R /tmp/ws1 log --no-graph -r @ -T commit_id)

cargo run -p cli -- -R /tmp/ws1 new
printf 'pub const VERSION: &str = "v2";\n' > /tmp/ws1/lib.rs
cargo run -p cli -- -R /tmp/ws1 describe -m "release v2"
REPO_ID=$(sed -n 's/^repo_id = "\(.*\)"/\1/p' /tmp/ws1/.jj/repo/store/config.toml)

# Clone into Workspace 2 and check out historical revision v1:
cargo run -p cli -- server clone --server http://127.0.0.1:8080 "$REPO_ID" /tmp/ws2
cargo run -p cli -- -R /tmp/ws2 new "$V1"

# Export JJ Server commits and bookmarks to a standard Git repo (read-only via GetOpHeads, never calling ReconcileOpHeads), or import an existing Git repo:
cargo run -p cli -- -R /tmp/ws1 bookmark set main -r @
cargo run -p cli -- -R /tmp/ws1 server export-git --bare --git-dir /tmp/exported.git
cargo run -p cli -- server import-git --server http://127.0.0.1:8080 --create --git-dir /tmp/exported.git

# Optional: enable the global per-user jj-server-daemon (pass --disable-disk-cache or set
# JJ_SERVER_DISABLE_DISK_CACHE=1 on jj-server-daemon for RAM-only mode on restricted tenants):
cargo run -p cli -- server daemon enable
cargo run -p cli -- server daemon status

# Run a 16-agent concurrent benchmark (spawns its own isolated temporary jj-server-daemon;
# pass --isolated-repos for per-agent UUIDv4 repos with JJ_SERVER_SYNC_PROJECT_COMMITS=0):
cargo xtask bench --agents 16 --commits-per-agent 4 --daemon

cargo xtask down --purge
```

## Deploying to Google Cloud and Spanner Omni

JJ Server supports three Google Cloud compute targets sharing a common [Cloud Spanner](https://cloud.google.com/spanner) ([server/sql/spanner_schema.sql](../server/sql/spanner_schema.sql)) and [Cloud Storage](https://cloud.google.com/storage) persistence tier. Passing `--peer-region` to `cargo xtask up` deploys a second regional server and bucket on `cloud-run` and `gce` (while `gke` deploys a single-region cluster):

<!--
Diagram styling and update instructions:
- Mermaid flowchart TD with rounded nodes, curvy basis arrows, storage cylinders, rounded subgraph, and Light/Dark-adaptive translucent fills (no theme override): subtle blue (#4C7BD90F / #4C7BD9) for clients, solid indigo (#4051B5 / #6C7EE1) for primary and peer servers, sky-blue cylinders (#2F9FDF24 / #2F9FDF) for Cloud Storage buckets, medium-blue cylinder (#4C7BD924 / #4C7BD9) for Cloud Spanner, airy tinted blue subgraph panel (#4C7BD908 / #4C7BD955), and #4C7BD9 arrows.
- To update: edit the node or edge declarations below and preview the rendered Mermaid block in Markdown.
-->
```mermaid
%%{init: {"themeVariables": {"fontSize": "13px"}, "flowchart": {"curve": "basis", "nodeSpacing": 44, "rankSpacing": 62, "padding": 16, "subGraphTitleMargin": {"top": 8, "bottom": 14}}}}%%
flowchart TD
    classDef client fill:#4C7BD90F,stroke:#4C7BD9,stroke-width:1.5px,rx:10,ry:10;
    classDef server fill:#4051B5,stroke:#6C7EE1,stroke-width:1.5px,color:#FFFFFF,rx:10,ry:10;
    classDef blobStore fill:#2F9FDF24,stroke:#2F9FDF,stroke-width:1.5px;
    classDef metaStore fill:#4C7BD924,stroke:#4C7BD9,stroke-width:1.5px;

    Clients("jj CLI & xtask smoke<br/>IAM / IAP / Port-Forward"):::client

    subgraph GCP["Google Cloud Project"]
        ComputeUS("Primary Server<br/>us-central1<br/>Run / GCE / GKE"):::server
        ComputeEU("Peer Server<br/>europe-west1<br/>Run / GCE"):::server
        GcsUS[("Cloud Storage<br/>us-central1")]:::blobStore
        Spanner[("Cloud Spanner<br/>Metadata & Origin Registry")]:::metaStore
        GcsEU[("Cloud Storage<br/>europe-west1")]:::blobStore
    end

    Clients -->|"HTTP/2 gRPC"| ComputeUS
    Clients -->|"HTTP/2 gRPC"| ComputeEU
    ComputeUS --> GcsUS
    ComputeUS ---> Spanner
    ComputeEU ---> Spanner
    ComputeEU --> GcsEU
    ComputeUS -.->|"Origin Fallback"| GcsEU
    ComputeEU -.->|"Origin Fallback"| GcsUS

    style GCP fill:#4C7BD908,stroke:#4C7BD955,stroke-width:1.5px,rx:12,ry:12

    linkStyle default stroke:#4C7BD9,stroke-width:1.5px
```

Given an authenticated `gcloud` CLI and project ID, `cargo xtask up` provisions the Cloud Spanner database, Cloud Storage bucket(s), service-account and Artifact Registry bindings, container image, and chosen compute target. Cloud Build runs under the project's build service account, which on newer projects is the Compute Engine default service account. That account needs `roles/storage.objectViewer` to read the build source bucket, `roles/artifactregistry.writer` to push images to Artifact Registry, and `roles/logging.logWriter` to write build logs:

```bash
export PROJECT_ID="your-gcp-project-id"

# Option 1: Serverless Cloud Run (HTTP/2 + IAM auth, optional --peer-region):
cargo xtask up cloud-run --project "$PROJECT_ID" --region us-central1 --peer-region europe-west1
cargo xtask smoke

# Option 2: Dedicated Compute Engine VM with bearer auth over a private IAP TCP tunnel
# (or pass --gce-public-ip --allow-cidr <CIDR> to assign a public IP restricted to those CIDRs):
cargo xtask up gce --project "$PROJECT_ID" --region us-central1
cargo xtask smoke

# Option 3: Single-region GKE Autopilot cluster with Workload Identity, bearer Secret, and ClusterIP port-forward:
cargo xtask up gke --project "$PROJECT_ID" --region us-central1
cargo xtask smoke

# Tear down compute while keeping storage (pass --purge to delete storage created by up):
cargo xtask down
```

Cloud Run enforces IAM identity tokens. Because the default [Dockerfile](../Dockerfile) sets `STORE_TYPE=sqlite` at `/data/jj_server.db` for standalone local containers, jj-server checks for `K_SERVICE` on startup and fails closed whenever SQLite or local filesystem blobs are configured on Cloud Run, requiring `STORE_TYPE=spanner` or `STORE_TYPE=postgres` paired with `GCS_BUCKET` or `S3_BUCKET`. Compute Engine stores the generated bearer token in [Secret Manager](https://cloud.google.com/secret-manager) (granting `roles/secretmanager.secretAccessor` on that secret alone to the VM service account and deleting the secret on `cargo xtask down`) and launches a Container-Optimized OS (`cos-stable`) VM with a startup script (`--metadata-from-file=startup-script=...`) that fetches the token from Secret Manager at boot, writes a `0600` `/run/jj-server/env` file containing the storage configuration and `JJ_SERVER_AUTH_TOKEN` (also saved in `.jj-server/state.json` or `.jj-server/<env>.json`), configures Artifact Registry Docker credentials via `docker-credential-gcr`, and runs the pinned digest image with `docker run --env-file /run/jj-server/env`. The token is never placed in GCE instance metadata, and the VM fails closed without starting jj-server if the Secret Manager fetch fails. The bearer token provides defense-in-depth against VPC-internal traffic (`default-allow-internal`), and VMs default to private networking (`--no-address`) reached over an Identity-Aware Proxy TCP tunnel. GKE applies [deploy/k8s/gcp/gke.yaml](../deploy/k8s/gcp/gke.yaml) with a generated Kubernetes `Secret` (`jj-server-auth`) mounted read-only at `/etc/jj-server/auth/tokens`, explicit `ephemeral-storage` requests and limits sized above the `2Gi` `/tmp` `emptyDir` volume (`STREAM_SPILL_BUDGET_MB=1536`), and a private `ClusterIP` service over `kubectl port-forward`.

Passing `--gce-public-ip` assigns an external IP and requires `--allow-cidr` to restrict external ingress. Because jj-server serves plaintext HTTP/2 gRPC inside the VM or pod, put a TLS-terminating load balancer, ingress, or service mesh in front of it, or keep the default IAP tunnel on untrusted networks. Separate `--env <name>` slots isolate Cloud Storage bucket, Cloud Spanner database, Cloud Run service, GKE cluster, and Artifact Registry container image references by tagging builds per environment and pinning immutable `@sha256:...` digests when available. Running `cargo xtask down` without `--purge` keeps created storage (and created `kind` clusters and PVCs) in the state file so a later `cargo xtask down --purge` deletes only resources created by that environment. Project-level resources stay in place after `cargo xtask down --purge`: the `jj-server-sa` service account, the `jj-server` Artifact Registry repository and its images, enabled Google Cloud APIs, and Private Google Access on the `default` subnet.

For self-hosted Kubernetes or on-premises [Spanner Omni](https://cloud.google.com/products/spanner/omni) deployments, pass `--spanner-omni` along with the endpoint URL, TLS/mTLS certificates, a bearer token file via `--auth-token-file` (or `--allow-unauthenticated` on an isolated private network), and shared object storage via `--gcs-bucket` or `--s3-bucket`. Use `--blob-path` only for single-replica deployments backed by a persistent volume; jj-server emits a startup warning when local filesystem blobs are paired with Cloud Spanner or PostgreSQL:

```bash
jj-server \
  --host=0.0.0.0 \
  --port=8080 \
  --auth-token-file=/etc/jj-server/auth-tokens \
  --store-type=spanner \
  --spanner-omni \
  --spanner-endpoint=https://spanner-omni.internal:9010 \
  --spanner-database=projects/omni/instances/default/databases/jj-server \
  --spanner-omni-ca-cert=/etc/jj-server/ca.pem \
  --spanner-omni-client-cert=/etc/jj-server/client.pem \
  --spanner-omni-client-key=/etc/jj-server/client.key \
  --blob-store=s3 \
  --s3-bucket=s3://jj-server-blobs \
  --s3-endpoint=https://minio.internal:9000
```

Binding jj-server to a non-loopback `--host` or `--metrics-listen` address (such as `0.0.0.0`) fails closed at startup unless one of the following modes is configured:

* **Static Bearer Tokens:** Pass `--auth-token-file` (`JJ_SERVER_AUTH_TOKEN_FILE`), which keeps secrets out of process arguments, or `--auth-token` (`JJ_SERVER_AUTH_TOKEN`).
* **OIDC JWT Validation:** Pass `--auth-oidc-issuer` (`JJ_SERVER_AUTH_OIDC_ISSUER`) and `--auth-oidc-audience` (`JJ_SERVER_AUTH_OIDC_AUDIENCE`), with optional `--auth-oidc-jwks-uri`, `--auth-oidc-ca-cert`, and `--auth-enforce-actor-repo-suffix`.
* **Kubernetes `TokenReview`:** Pass `--auth-k8s-tokenreview-url` (`JJ_SERVER_AUTH_K8S_TOKENREVIEW_URL`) and `--auth-k8s-tokenreview-aud` (`JJ_SERVER_AUTH_K8S_TOKENREVIEW_AUD`), with optional `--auth-k8s-ca-cert` and `--auth-k8s-sa-token-file`.
* **Explicit Unauthenticated Mode:** Set `--allow-unauthenticated` (`JJ_SERVER_ALLOW_UNAUTHENTICATED=true`) behind an authenticating proxy such as Cloud Run IAM or an isolated container network.

Clients authenticate by setting `JJ_SERVER_CLIENT_AUTH_TOKEN`. gRPC health probes and the observability endpoints on `--metrics-listen` (`METRICS_LISTEN`: `/healthz`, `/statz`, `/perfz`, and Prometheus `/metrics`, plus loopback-only `POST /perfz/reset`) stay open for probes and scrapers, while `jj_server.v1.Admin` gRPC on `--metrics-listen` uses the server authentication layer. When `--allow-unauthenticated` is set, `jj_server.v1.Admin` on `--metrics-listen` also runs without authentication, so isolate `--metrics-listen` behind the same authenticating proxy or a strict network policy.

## Self-Hosted PostgreSQL, S3-Compatible Storage, and Multi-Agent GKE Profiles

All storage backends compile into jj-server with no Cargo feature flags. For self-hosted PostgreSQL 17 and S3-compatible object storage (such as MinIO, Cloudflare R2, or Amazon S3), pair `--store-type=postgres` with `--blob-store=s3` (or Cloud Storage via `--gcs-bucket` / `GCS_BUCKET`). Supply PostgreSQL connection URLs with `POSTGRES_URL` or `DATABASE_URL` environment variables whenever a password is present so credentials stay out of process arguments; `--postgres-url`, `--postgres-max-conns`, `--postgres-auto-migrate`, and `--postgres-ca-cert` configure pool sizing, migrations, and TLS verification. PostgreSQL runs mutable transactions under explicit `READ COMMITTED` isolation with narrow row locks and lock-free `commits.commit_xid` (`xid8` / `pg_snapshot_xmin()`) incremental commit watermarks (no per-project mutable counter row lock). S3 accepts `--s3-bucket` plus optional `--s3-endpoint`, `--s3-location-id` (`S3_LOCATION_ID`), `--s3-region`, `--s3-access-key` (`S3_ACCESS_KEY_ID` or `AWS_ACCESS_KEY_ID`), `--s3-path-style`, `--s3-auto-create-bucket`, and `--s3-peer-buckets`, reading secret credentials from `S3_SECRET_ACCESS_KEY` (or `AWS_SECRET_ACCESS_KEY`) and optional temporary session tokens from `S3_SESSION_TOKEN` (or `AWS_SESSION_TOKEN`) environment variables. Grant bucket credentials `s3:ListBucket` in addition to `s3:GetObject` and `s3:PutObject` so bucket existence probes and missing-object lookups return `404` rather than `403`. Set `--s3-location-id` (`S3_LOCATION_ID`) in multi-site shared-metadata deployments where separate S3 or MinIO clusters are reached through identical internal endpoint URLs such as `http://minio:9000`. Like `--store-type=spanner`, PostgreSQL requires an explicit blob store: Cloud Storage (`--gcs-bucket`) or S3 (`--s3-bucket`) is recommended, while `--blob-path` is safe only on single-replica deployments backed by a persistent volume and logs a startup warning when paired with PostgreSQL or Cloud Spanner. Cross-request in-process server caches are opt-in and disabled by default (`--server-project-cache-entries` and `--blob-cache-mb`, both defaulting to `0`), while operation-head reconciliation uses per-request caches.

Two multi-replica GKE Agent Substrate manifests deploy the same jj-server image with OIDC actor JWT + Kubernetes `TokenReview` authentication, opt-in 16 KiB inline blobs and 2 GiB in-memory LRU blob caching, and `/statz` + `/metrics` on port `50052`:

* **Cloud Spanner + Cloud Storage ([deploy/k8s/gcp/gke-substrate.yaml](../deploy/k8s/gcp/gke-substrate.yaml)):** Runs 4 stateless replicas over native Cloud Spanner and Cloud Storage using Workload Identity (`Service` exposes gRPC on `50051 -> 8080` and observability on `50052 -> 50052`).
* **PostgreSQL + MinIO / S3 ([deploy/k8s/gcp/gke-substrate-postgres.yaml](../deploy/k8s/gcp/gke-substrate-postgres.yaml)):** Runs 4 stateless replicas targeting CloudNativePG (`DATABASE_URL` from Secret `jj-server-postgres-app` and CA bundle Secret `jj-server-pg-ca`) and S3-compatible object storage (`jj-server-s3-credentials`) with the same auth and observability configuration.
* **Actor Sandbox Bootstrap ([deploy/k8s/gcp/substrate-actor-init.sh](../deploy/k8s/gcp/substrate-actor-init.sh)):** Requires `ATESPACE` and `ACTOR_NAME`, computes an injective `<8-hex>_<atespace>_<actorName>` `REPO_ID` within the 128-byte limit, initializes a local working copy (`--working-copy-type=local --index-commit="$BASE_COMMIT"`), disables jj-server-daemon, and sets `JJ_SERVER_SYNC_PROJECT_COMMITS=0` and `JJ_SERVER_USE_DAEMON=0`.

### PostgreSQL Operational Guidance

* **Cluster-Wide Watermark Horizon:** Incremental commit sync advances watermarks using `pg_snapshot_xmin(pg_current_snapshot())`, which tracks the oldest active transaction across the entire PostgreSQL cluster. Keep JJ Server on a dedicated cluster or avoid unrelated long-running transactions on the same cluster so watermarks stay current. Pooled server sessions enforce default `statement_timeout`, `lock_timeout`, and `idle_in_transaction_session_timeout` settings to bound stuck queries and idle transactions.
* **Logical Backup and Restore (`pg_dump` / `pg_restore`):** Restoring a logical dump onto a new PostgreSQL cluster changes the cluster's `system_identifier`. Commit sync watermarks include the cluster identity, so clients detect the cluster change and fall back to a full index sync. Avoid replaying raw `xid8` values from an earlier cluster into a new one.
* **Production TLS Verification:** Specify `sslmode=verify-full` (or `sslmode=verify-ca` paired with `--postgres-ca-cert` / `POSTGRES_CA_CERT`) in production PostgreSQL connection URLs. Omitting `sslmode` defaults to `prefer` for `libpq` compatibility in local and Compose development only when `--postgres-ca-cert` / `POSTGRES_CA_CERT` is unset. When `--postgres-ca-cert` / `POSTGRES_CA_CERT` is set, omitting `sslmode` enforces `verify-full` against that CA bundle, and `sslmode=disable`, `sslmode=prefer`, and Unix-domain socket hosts are rejected fail-closed.
