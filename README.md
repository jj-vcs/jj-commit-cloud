# jj-commit-cloud

jj-commit-cloud keeps a [jj](https://github.com/jj-vcs/jj) (Jujutsu) repository in a shared service. Commits, directory trees, file contents, and the operation log live in a database and an object store behind [jj-cc-server](server/), where standard jj keeps them in `.git/` and `.jj/` directories on one disk. Any workstation, VM, or short-lived sandbox can open the same repository without cloning it first, and several people or coding agents can write to it at the same time without lock files.

Daily work does not change. `jj status`, `jj diff`, `jj new`, `jj describe`, `jj rebase`, `jj squash`, `jj op log`, and `jj undo` behave in a cloud-backed workspace the way they do in a local checkout, because the [Commit Cloud CLI](cli/) is upstream jj with [remote storage backends](lib/) plugged in. Existing Git repositories can be imported and exported, and an optional per-user [caching daemon](daemon/) keeps repeated reads local. The companion project [jj-vfs](https://github.com/jj-vcs/jj-vfs) is building on-demand virtual checkouts for these workspaces.

<!--
Diagram styling and update instructions:
- Mermaid flowchart with rounded nodes and the jj documentation palette: indigo #4051B5 borders and emphasis fill, navy #0E254F text, lavender #EDF2FA and #F7F9FC panels, and #4C7BD9 arrows that read on light and dark pages. No green, yellow, or red. Shape and line style carry the meaning: cylinders are storage, the filled box is the server, a dashed outline is a companion project, and dotted arrows are the optional cached path.
- To update: edit the node or edge declarations below and preview the rendered Mermaid block in Markdown.
-->
```mermaid
%%{init: {"theme": "base", "themeVariables": {"fontSize": "13px", "lineColor": "#4C7BD9", "primaryColor": "#FFFFFF", "primaryBorderColor": "#4051B5", "primaryTextColor": "#0E254F", "clusterBkg": "#F7F9FC", "clusterBorder": "#C5D2E4", "titleColor": "#0E254F", "edgeLabelBackground": "#FFFFFF"}, "flowchart": {"nodeSpacing": 22, "rankSpacing": 40, "padding": 10}}}%%
flowchart LR
    classDef client fill:#FFFFFF,stroke:#4051B5,stroke-width:1.5px,color:#0E254F,rx:10,ry:10;
    classDef companion fill:#FFFFFF,stroke:#4051B5,stroke-width:1.5px,stroke-dasharray:5 4,color:#0E254F,rx:10,ry:10;
    classDef server fill:#4051B5,stroke:#0E254F,stroke-width:1.5px,color:#FFFFFF,rx:10,ry:10;
    classDef store fill:#EDF2FA,stroke:#0E254F,stroke-width:1.5px,color:#0E254F;

    subgraph Machine["Each workstation, VM, or agent sandbox"]
        Cli("jj client"):::client
        Vfs("jj-vfs<br/>virtual checkout"):::companion
        Daemon("jj-cc-daemon<br/>optional local cache"):::client
    end

    subgraph Service["Commit Cloud service"]
        Server("jj-cc-server"):::server
        Db[("Metadata<br/>SQLite, PostgreSQL,<br/>or Cloud Spanner")]:::store
        Blob[("File contents<br/>local disk, S3,<br/>or Cloud Storage")]:::store
    end

    Cli --> Server
    Vfs --> Server
    Cli -.-> Daemon
    Vfs -.-> Daemon
    Daemon -.-> Server
    Server --> Db
    Server --> Blob

    style Machine rx:12,ry:12
    style Service rx:12,ry:12

    linkStyle default stroke-width:1.5px
```

Solid arrows are direct calls to the server. Dotted arrows are the optional path through the local cache. Cylinders are storage, and the dashed outline marks jj-vfs as a companion project.

## Project Status

jj-commit-cloud is under active development. The wire protocol and the database schemas still change without migrations, so use it to evaluate and experiment, and keep important work in another repository as well.

## Try It

You need either Docker or Podman, or a Rust toolchain. You do not need to know Rust for either path. Both start a server that keeps metadata in SQLite and file contents on local disk.

Start by getting the source:

```bash
git clone https://github.com/jj-vcs/jj-commit-cloud.git
cd jj-commit-cloud
```

### With Docker or Podman

Two commands, and nothing is installed on your machine besides container images. With Podman, replace `docker` with `podman`.

```bash
docker build --target try -t jj-cc-try .
docker run --rm -it jj-cc-try
```

The first command compiles the project inside a container, which takes several minutes and longer on a laptop. The second starts jj-cc-server inside the container and opens a shell with the jj client, ready for [Your First Cloud Repository](#your-first-cloud-repository). To run the end-to-end check, use `docker run --rm jj-cc-try smoke`.

Everything in this container is discarded when you exit the shell. `docker image rm jj-cc-try` removes the image afterwards, and `docker builder prune` clears unused build cache for every image on the machine. To run the server as its own container, with Compose, or on Kubernetes, see the [Developer and Deployment Guide](docs/development-and-deployment.md#launching-topologies-with-cargo-xtask-and-compose).

### With Rust

Install Rust with [rustup](https://rustup.rs) and a C compiler (`sudo apt-get install build-essential` on Debian and Ubuntu). The first build takes several minutes.

```bash
cargo xtask up sqlite
cargo build --release -p cli -p jj-commit-cloud-daemon
export PATH="$PWD/target/release:$PATH" SERVER=http://127.0.0.1:8080
```

The first command builds and starts the server, in a container when Docker or Podman is present and as a local process otherwise. The second builds a `jj` that includes the `jj cc` commands, and the third makes this terminal use it in place of any jj you already have installed. `cargo xtask smoke` runs the end-to-end check and `cargo xtask down` stops the server.

### Your First Cloud Repository

These commands are the same for both paths. `SERVER` is already set.

```bash
export JJ_USER="Your Name" JJ_EMAIL=you@example.com

# Create a repository on the server and a workspace for it:
jj cc init --server "$SERVER" --create --repo-id hello-repo ~/ws1
cd ~/ws1
echo 'hello commit cloud' > README.txt
jj describe -m "add greeting"
jj new -m "next change"
jj log

# Open the same repository in a second workspace. Nothing is copied from ~/ws1:
jj cc clone --server "$SERVER" hello-repo ~/ws2
cd ~/ws2
jj log
jj cc workspace list
```

The second `jj log` prints something like this, with your own change IDs:

```text
@  oxptppmo you@example.com 2026-12-01 17:07:17 ws-0f66c506@ 9adb2874
│  (empty) (no description set)
○  vttoquno you@example.com 2026-12-01 17:07:17 default@ ddd19b75
│  (empty) next change
○  qzuusuwt you@example.com 2026-12-01 17:07:17 a796b708
│  add greeting
◆  zzzzzzzz root() 00000000
```

The `add greeting` commit is there because it lives on the server and not in either directory, and `default@` shows where the first workspace is.

From here you can turn on the local cache with `jj cc daemon enable`, export to a Git repository with `jj cc export-git --bare --git-dir /tmp/exported.git` after `jj bookmark set main -r @-`, or bring an existing Git repository in with `jj cc import-git --server "$SERVER" --create --git-dir <path>`.

## Storage Options

jj-cc-server stores metadata (commits, trees, operations, workspaces) in a database and file contents in a blob store. The same binary and container image serve every row below, and the choice is made with `STORE_TYPE` and `BLOB_STORE` settings.

| Metadata | File contents | Suited to | How to run it |
| :--- | :--- | :--- | :--- |
| In-memory | In-memory | Tests and short demos. Data is lost on restart. | `cargo xtask up memory` |
| [SQLite](https://www.sqlite.org/) | Local disk | One machine, such as a laptop or a single VM. | [Try It](#try-it) |
| [PostgreSQL](https://www.postgresql.org/) | S3-compatible storage such as MinIO or Amazon S3 | Self-hosted deployments with several server replicas. | [Running on PostgreSQL and S3-Compatible Storage](docs/postgres.md) |
| [Cloud Spanner](https://cloud.google.com/spanner) | [Cloud Storage](https://cloud.google.com/storage) | Google Cloud, in one region or several. | [Running on Google Cloud](docs/google-cloud.md) |

[Spanner Omni](https://cloud.google.com/products/spanner/omni) works in place of Cloud Spanner outside Google Cloud, and the Cloud Spanner and Cloud Storage emulators cover local testing of that pairing; see the [Developer and Deployment Guide](docs/development-and-deployment.md).

## Why Commit Cloud

Local version control stores an entire repository inside a `.git/` directory on one disk. That model works well for a single checkout on one laptop, yet runs into three bottlenecks as repositories grow and as developers, cloud IDEs, and coding agents work in parallel:

* **Repeated Clones Across Machines and Sandboxes:** Every new workstation, CI job, or short-lived agent sandbox must download gigabytes of packfiles onto local disk before reading a single file or authoring a commit.
* **Lock Contention and Blocking Conflicts:** Concurrent processes sharing a checkout contend on `.git/index.lock` and reference locks, while merge conflicts write conflict markers onto disk and halt rebases mid-stack until resolved by hand.
* **Machine-Bound Work in Progress:** Unpushed commits, working-copy edits, and undo history exist only on the machine where they were created, forcing users and agents to push temporary branches just to inspect or resume an active stack elsewhere.

## How Commit Cloud Works

### Projects, Repositories, and Workspaces

One Commit Cloud deployment serves an entire team or organization, separating shared codebase history from each person's or agent's active state:

* **Projects** own an isolated pool of immutable commits, directory trees, symlinks, and file-ownership records. Unrelated codebases, such as an operating-system kernel and a web service, live in separate projects on the same server with disjoint commit histories.
* **Repositories** belong to a project and own an independent operation log, active operation heads, bookmarks, and working-copy commit pointers (`@`). Dozens of developers and coding agents working on the same codebase share the project's deduplicated commits and files without interfering with one another's bookmarks or `jj undo` history. Standalone repositories created without `--project-id` receive a private project by default. Large fleets sharing one project can opt out of shared-project commit sync with `commit-cloud.sync-project-commits = false` and index specific commits on demand via `jj cc init --index-commit <commit-id>`.
* **Workspaces** represent individual local or virtual checkouts attached to a repository (`jj cc workspace`), syncing their checked-out commit, trees, and sparse patterns to the server so tools and orchestrators can inspect active sandboxes across hosts.

<!--
Diagram styling and update instructions:
- Mermaid flowchart with rounded nodes and the jj documentation palette: indigo #4051B5 borders and emphasis fill, navy #0E254F text, lavender #EDF2FA and #F7F9FC panels, and #4C7BD9 arrows that read on light and dark pages. No green, yellow, or red. The filled box is the shared project, tinted boxes are repositories, and white boxes are workspaces.
- To update: edit the node or edge declarations below and preview the rendered Mermaid block in Markdown.
-->
```mermaid
%%{init: {"theme": "base", "themeVariables": {"fontSize": "13px", "lineColor": "#4C7BD9", "primaryColor": "#FFFFFF", "primaryBorderColor": "#4051B5", "primaryTextColor": "#0E254F", "clusterBkg": "#F7F9FC", "clusterBorder": "#C5D2E4", "titleColor": "#0E254F", "edgeLabelBackground": "#FFFFFF"}, "flowchart": {"nodeSpacing": 22, "rankSpacing": 40, "padding": 10}}}%%
flowchart TD
    classDef project fill:#4051B5,stroke:#0E254F,stroke-width:1.5px,color:#FFFFFF,rx:10,ry:10;
    classDef repo fill:#EDF2FA,stroke:#4051B5,stroke-width:1.5px,color:#0E254F,rx:10,ry:10;
    classDef ws fill:#FFFFFF,stroke:#4051B5,stroke-width:1.5px,color:#0E254F,rx:10,ry:10;

    Project("Project<br/>one codebase: shared commits, trees, and files"):::project
    RepoA("Repository<br/>Alice's operation log and bookmarks"):::repo
    RepoB("Repository<br/>a coding agent's operation log and bookmarks"):::repo
    Ws1("Workspace<br/>laptop checkout"):::ws
    Ws2("Workspace<br/>cloud VM checkout"):::ws
    Ws3("Workspace<br/>sandbox checkout"):::ws

    Project --> RepoA
    Project --> RepoB
    RepoA --> Ws1
    RepoA --> Ws2
    RepoB --> Ws3

    linkStyle default stroke-width:1.5px
```

One project holds the history of a codebase once. Each person or agent gets a repository on top of it, and each checkout is a workspace.

### Lock-Free Concurrency and Stored Conflicts

Writers never acquire repository locks. Parallel edits from multiple terminals or coding agents append concurrent entries to the repository's operation log, and jj-cc-server merges divergent operation heads on the server using jj's 3-way view merge and algebraic tree conflict representation (`Merge<TreeId>`).

<!--
Diagram styling and update instructions:
- Mermaid flowchart with rounded nodes and the jj documentation palette: indigo #4051B5 borders and emphasis fill, navy #0E254F text, lavender #EDF2FA and #F7F9FC panels, and #4C7BD9 arrows that read on light and dark pages. No green, yellow, or red. White boxes are operations written by clients and the filled box is the merge the server records.
- To update: edit the node or edge declarations below and preview the rendered Mermaid block in Markdown.
-->
```mermaid
%%{init: {"theme": "base", "themeVariables": {"fontSize": "13px", "lineColor": "#4C7BD9", "primaryColor": "#FFFFFF", "primaryBorderColor": "#4051B5", "primaryTextColor": "#0E254F", "clusterBkg": "#F7F9FC", "clusterBorder": "#C5D2E4", "titleColor": "#0E254F", "edgeLabelBackground": "#FFFFFF"}, "flowchart": {"nodeSpacing": 22, "rankSpacing": 40, "padding": 10}}}%%
flowchart LR
    classDef op fill:#FFFFFF,stroke:#4051B5,stroke-width:1.5px,color:#0E254F,rx:10,ry:10;
    classDef merged fill:#4051B5,stroke:#0E254F,stroke-width:1.5px,color:#FFFFFF,rx:10,ry:10;

    Start("Operation 1<br/>shared starting point"):::op
    A("Operation 2a<br/>Alice rebases a stack"):::op
    B("Operation 2b<br/>an agent adds a commit"):::op
    Merged("Operation 3<br/>jj-cc-server merges both"):::merged

    Start --> A --> Merged
    Start --> B --> Merged

    linkStyle default stroke-width:1.5px
```

Neither writer waits for the other. Both operations are recorded, and the server adds a third that combines them.

### Git Compatibility and Migration

Today, commits, directory trees, symlinks, submodules, and files are identified by Git-compatible content hashes. An existing Git repository imports into Commit Cloud (`jj cc import-git`) and exports back to Git (`jj cc export-git`) with the same commit hashes, so teams can adopt Commit Cloud alongside existing Git hosts and CI pipelines.

That one-to-one match describes the current implementation and may change. The plan is for each commit to carry several identifiers, one for each version control system it is synced with, so the same history can be exchanged with Git and with other systems. Commits already carry a map of external identifiers for this purpose; see [Object Identity and Planned Hash Evolution](docs/data-model.md#object-identity-and-planned-hash-evolution).

### Local Caching, Virtual Workspaces, and Server Storage

Enabling the per-user [local caching daemon](daemon/) routes workspace traffic over a local socket and serves warm commit, tree, symlink, file, view, and operation reads from memory and local disk. Pairing with [jj-vfs](https://github.com/jj-vcs/jj-vfs) mounts trees on demand without downloading untouched files.

On the server, the metadata store and the blob store are chosen separately; see [Storage Options](#storage-options). When cross-region Cloud Storage replication lags, regional servers fall back to the origin bucket. The server supports Bearer, OIDC JWT, and Kubernetes `TokenReview` authentication, along with optional `/healthz`, `/statz`, and Prometheus `/metrics` endpoints.

## Documentation

Guides for running the server:

* **[Running on PostgreSQL and S3-Compatible Storage](docs/postgres.md):** Start a local PostgreSQL and MinIO stack in containers, then point the server at your own database and bucket.
* **[Running on Google Cloud](docs/google-cloud.md):** Deploy to Cloud Run, Compute Engine, or GKE with Cloud Spanner and Cloud Storage.
* **[Running the Server on Cloud Spanner](docs/spanner.md):** Step-by-step guide to build jj-cc-server and the jj CLI, create a Cloud Spanner or emulator database, connect two workspaces, and verify concurrent-writer reconciliation with expected output for each step.
* **[Developer and Deployment Guide](docs/development-and-deployment.md):** Workspace crate layout, building and running tests, local Docker/Podman and Kubernetes topologies, and cloud deployment workflows.

Design and internals:

* **[System Design](docs/design.md):** End-to-end architecture, how independent projects and shared repository pools work, pluggable `jj_lib` storage backends, life of a command, client workflows, and future directions.
* **[Design Decisions](docs/decisions/README.md):** Why core boundaries exist, which designs were rejected, and the invariants across storage, reconciliation, process boundaries, hierarchy, portability, and access control.
* **[Data Model and Storage Layout](docs/data-model.md):** Domain entities (projects, repositories, operations, views, workspaces, commits, trees, and blobs), canonical hashing, comparison with local Git storage, and database schemas.
* **[Cloud Spanner and Cloud Storage Architecture](docs/spanner-and-gcs-design.md):** Separating graph metadata from file byte streams, Spanner table layout, lock-free operation-head concurrency, and cross-region replication-lag recovery.

Project:

* **[Roadmap](docs/roadmap.md):** Feature matrix of what is available on main, what is in progress, and what is planned.
* **[Contributing](docs/contributing.md):** Contribution workflow and Contributor License Agreement (CLA) details.

## License

Licensed under the [Apache License, Version 2.0](LICENSE); see [Contributing](docs/contributing.md#source-code-headers) for the required source-file copyright header.
