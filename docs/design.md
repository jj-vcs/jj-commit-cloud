# JJ Server Design

## Summary

JJ Server stores a [jj](https://github.com/jj-vcs/jj) repository's commits, directory trees, file contents, and operation log in a [remote gRPC service](../server/) instead of a local `.git/` directory. It pairs with [jj-vfs](https://github.com/jj-vcs/jj-vfs) for on-demand virtual workspaces while keeping upstream's local `GitBackend` intact in the same [CLI binary](../cli/src/main.rs).

A single JJ Server deployment isolates unrelated codebases into separate projects with disjoint commit histories. Within a project, multiple developer and coding-agent repositories share one deduplicated pool of commits, trees, symlinks, and files. On the server, the [storage coordinator](../server/src/store/mod.rs) separates transactional graph metadata from immutable file byte streams. Metadata lives in memory, [SQLite](https://www.sqlite.org/), [PostgreSQL](https://www.postgresql.org/), or [Cloud Spanner](https://cloud.google.com/spanner), while blobs live in memory, on local disk, in S3-compatible object storage, or in [Cloud Storage](https://cloud.google.com/storage) with cross-region origin fallback.

The service adds server-side 3-way operation-head reconciliation, server-tracked workspace state, repository deletion (`DeleteRepository`), lossless Git import and export, and an optional per-user [local caching daemon](../daemon/). It supports Bearer, OIDC, and Kubernetes authentication along with `/statz` and Prometheus `/metrics` observability, letting developers and coding agents share live repository state across machines without local locks. Milestone 1 uses 20-byte Git SHA-1 digests while keeping storage keys length-agile and recording external VCS digests and verified actor attribution, following [Mononoke](https://github.com/facebookexperimental/mononoke)'s Bonsai model. Future prolly-tree directories and tree deltas can therefore evolve internal identifiers without breaking Git compatibility. For entity relationships and physical storage schemas, see [Data Model](data-model.md). For architectural boundaries, rejected alternatives, and invariants, see [Design Decisions](decisions/README.md).

## Context

### Background

Storing version control state inside a single machine's `.git/` directory works well for one person working in one checkout, yet local-disk storage runs into three structural limits when repositories grow large or when developers, IDEs, and coding agents work in parallel:

* **Repeated Clones Across Machines and Sandboxes:** Every new workstation, CI job, or short-lived agent sandbox must download packfiles onto local disk before reading a single file or authoring a change.
* **Filesystem Lock Contention and Blocking Conflicts:** Processes sharing a local checkout contend on `.git/index.lock` and reference locks, while merge conflicts write text markers onto disk and halt rebases mid-stack until resolved by hand.
* **Machine-Bound Work in Progress:** Unpushed commits, working-copy edits, and undo history exist only on the disk where they were created. Picking up an in-progress stack from a second machine, or letting an orchestrator or code-review surface inspect an agent's intermediate commits, requires pushing throwaway branches to a Git host.

### Core Tenets From jj

JJ Server builds on the architectural properties of upstream jj rather than inventing a separate version control model (see upstream's [Core Tenets](https://docs.jj-vcs.dev/latest/core_tenets/), [Architecture](https://docs.jj-vcs.dev/latest/technical/architecture/), and [Glossary](https://docs.jj-vcs.dev/latest/glossary/)):

* **Separation of Library and UI:** Core version control algorithms live in a standalone Rust library (`jj_lib`) with no terminal dependencies, allowing the exact same merge, rebase, and revset logic to run in the workstation CLI and inside jj-server.
* **Storage-Independent Traits:** All persistence sits behind pluggable traits for commits, the operation log, operation heads, the commit index, and the working copy. Local repositories back those traits with `.git/` files; JJ Server backs them with gRPC calls.
* **Working Copy as a Commit:** The working directory is modeled as an ordinary commit (`@`). Commands snapshot modified files into `@` before running, removing the staging area and dirty-checkout errors ([Working Copy](https://docs.jj-vcs.dev/latest/working-copy/)).
* **Stored Conflicts:** Merge conflicts are stored inside commits as algebraic sums and differences of trees (`Merge<TreeId>`) rather than conflict markers on disk, allowing rebases to succeed and cascade to descendants ([Technical Conflicts](https://docs.jj-vcs.dev/latest/technical/conflicts/)).
* **The Operation Log as the Source of Truth:** Every change to visible heads, [bookmarks](https://docs.jj-vcs.dev/latest/bookmarks/), or `@` appends an immutable node to the [operation log](https://docs.jj-vcs.dev/latest/operation-log/) ([Concurrency](https://docs.jj-vcs.dev/latest/technical/concurrency/)), turning concurrent mutations into mergeable branches and making every action reversible with `jj undo`.

## Design

### System Overview

JJ Server makes two architectural shifts relative to a local jj repository:

1. **Remote History and Operation Logs:** Commits, directory trees, symlinks, file contents, views, and operations are persisted through jj-server rather than inside `.jj/` on one machine, shrinking the local `.jj/` directory to backend configuration markers, an incremental commit index, and working-copy file `stat` caches.
2. **Views Decoupled From Large Commit Graphs:** A repository's view records only its visible head commits, bookmarks, and working-copy commits (`@`). This small window over remote commit storage lets any machine open a repository without downloading full history upfront.

<!--
Diagram styling and update instructions:
- Mermaid flowchart LR with rounded nodes, curvy basis arrows, storage cylinders, rounded subgraphs, and Light/Dark-adaptive translucent fills (no theme override): subtle blue (#4C7BD90F / #4C7BD9) for CLI, dashed companion jj-vfs, soft violet (#8E6CC424 / #8E6CC4) for jj-server-daemon cache, solid indigo (#4051B5 / #6C7EE1) for server, medium-blue metadata cylinder (#4C7BD924 / #4C7BD9), sky-blue object storage cylinder (#2F9FDF24 / #2F9FDF), airy tinted blue subgraph panels (#4C7BD908 / #4C7BD955), and #4C7BD9 arrows.
- To update: edit the node or edge declarations below and preview the rendered Mermaid block in Markdown.
-->
```mermaid
%%{init: {"themeVariables": {"fontSize": "13px"}, "flowchart": {"curve": "basis", "nodeSpacing": 20, "rankSpacing": 36, "padding": 14, "subGraphTitleMargin": {"top": 6, "bottom": 10}}}}%%
flowchart LR
    classDef client fill:#4C7BD90F,stroke:#4C7BD9,stroke-width:1.5px,rx:10,ry:10;
    classDef companion fill:#4C7BD90A,stroke:#4C7BD9,stroke-width:1.5px,stroke-dasharray:5 4,rx:10,ry:10;
    classDef cache fill:#8E6CC424,stroke:#8E6CC4,stroke-width:1.5px,rx:10,ry:10;
    classDef server fill:#4051B5,stroke:#6C7EE1,stroke-width:1.5px,color:#FFFFFF,rx:10,ry:10;
    classDef metaStore fill:#4C7BD924,stroke:#4C7BD9,stroke-width:1.5px;
    classDef blobStore fill:#2F9FDF24,stroke:#2F9FDF,stroke-width:1.5px;

    subgraph Client["Workstation / Sandbox"]
        Cli("jj<br/>CLI"):::client
        Vfs("jj-vfs<br/>FUSE Mount"):::companion
        Daemon("jj-server-daemon<br/>L1/L2 Cache"):::cache
    end

    subgraph Service["JJ Server"]
        Server("jj-server<br/>Remote Server"):::server
        Db[("Spanner / Postgres /<br/>SQLite / Memory")]:::metaStore
        Obj[("Cloud Storage / S3 /<br/>Disk Blobs")]:::blobStore
    end

    Cli -.-> Daemon
    Vfs -.-> Daemon
    Daemon -.-> Server
    Cli --> Server
    Vfs --> Server
    Server --> Db
    Server --> Obj

    style Client fill:#4C7BD908,stroke:#4C7BD955,stroke-width:1.5px,rx:12,ry:12
    style Service fill:#4C7BD908,stroke:#4C7BD955,stroke-width:1.5px,rx:12,ry:12

    linkStyle default stroke:#4C7BD9,stroke-width:1.5px
```

### Hosting Independent Codebases and Shared Project Pools

One JJ Server deployment serves an entire team or organization across many workspaces, whereas a local `.git/` directory serves a single checkout on one disk. Serving an organization requires supporting two distinct sharing patterns at the same time: hosting unrelated codebases whose histories never intersect, and letting dozens of humans and coding agents collaborate on the same codebase without duplicating its history.

JJ Server models both patterns through two explicit scopes in the [server storage layer](../server/src/store/mod.rs); see [Data Model](data-model.md) for table layouts:

1. **Projects (`project_id`) for Independent Commit Graphs:** Each project owns an isolated pool of immutable commits, directory trees, symlinks, and file-ownership links. Two unrelated codebases, such as an operating-system kernel and a billing web service, live in separate projects on the same JJ Server deployment with disjoint commit graphs and zero cross-project visibility. Initializing a repository without `--project-id` creates a dedicated project by default, giving standalone repositories a private commit graph.
2. **Repositories (`repo_id`) for Isolated Views Over a Shared Pool:** Multiple repositories bound to the same project share every commit, tree, symlink, and file in that project's pool without re-uploading common history. At the same time, each repository keeps its own independent operation log, active operation heads, bookmarks, and `@` working-copy commits. File contents are stored once by content hash in `BlobStore`, gated by per-project ownership records (`ProjectBlobs`) so one project cannot read or probe files belonging to another project.

Consider three repositories hosted on one jj-server cluster: `repo-kernel` in project `kernel`, and `repo-alice` plus `repo-agent-7` both in project `webapp`. Commits written in `repo-kernel` exist only inside `kernel`'s graph. When `repo-agent-7` snapshots an experimental stack in `webapp`, its commits and trees land in `webapp`'s shared pool. Alice's bookmarks and `jj log` output in `repo-alice` stay undisturbed, yet Alice or a code-review tool can inspect, diff, or rebase onto `repo-agent-7`'s commit by commit ID without fetching packfiles.

<!--
Diagram styling and update instructions:
- Mermaid flowchart LR with rounded nodes, curvy basis arrows, storage cylinder, and Light/Dark-adaptive translucent fills (no theme override): warm amber (#E07A3824 / #D9732B) for per-repository views/oplogs, solid indigo (#4051B5 / #6C7EE1) for project-scoped commit-graph pools, sky-blue cylinder (#2F9FDF24 / #2F9FDF) for physical BlobStore, and #4C7BD9 arrows.
- To update: edit the node or edge declarations below and preview the rendered Mermaid block in Markdown.
-->
```mermaid
%%{init: {"themeVariables": {"fontSize": "12px"}, "flowchart": {"curve": "basis", "nodeSpacing": 18, "rankSpacing": 34, "padding": 8}}}%%
flowchart LR
    classDef repo fill:#E07A3824,stroke:#D9732B,stroke-width:1.5px,rx:10,ry:10;
    classDef project fill:#4051B5,stroke:#6C7EE1,stroke-width:1.5px,color:#FFFFFF,rx:10,ry:10;
    classDef blob fill:#2F9FDF24,stroke:#2F9FDF,stroke-width:1.5px;

    RepoK("repo-kernel<br/>Private OpLog & View"):::repo
    ReposW("repo-alice, repo-agent-7<br/>Separate OpLogs & Views"):::repo

    ProjK("Project: kernel<br/>Disjoint Commit Graph"):::project
    ProjW("Project: webapp<br/>Shared Commit Graph"):::project

    Blobs[("BlobStore<br/>Deduplicated Bytes<br/>Scoped per Project")]:::blob

    RepoK -->|"project_id"| ProjK
    ReposW -->|"project_id"| ProjW
    ProjK -->|"ProjectBlobs"| Blobs
    ProjW -->|"ProjectBlobs"| Blobs

    linkStyle default stroke:#4C7BD9,stroke-width:1.5px
```

### Pluggable Storage Backends

jj selects how to open a repository by reading small type-marker files inside `.jj/repo/` and `.jj/working_copy/`. Creating or cloning a JJ Server workspace writes `"jj_server"` into those markers and records the server URL and repository ID in `.jj/repo/store/config.toml`. Standard jj commands run inside that directory then dispatch to the [client library](../lib/) implementations below, while ordinary Git repositories continue using `GitBackend`:

| Subsystem | Upstream Trait | JJ Server Implementation | Upstream Default | Responsibility |
| :--- | :--- | :--- | :--- | :--- |
| **Commit Backend** | [Backend](https://github.com/jj-vcs/jj/blob/v0.47.1/lib/src/backend.rs) | [JjServerBackend](../lib/src/backend/mod.rs) | [GitBackend](https://github.com/jj-vcs/jj/blob/v0.47.1/lib/src/git_backend.rs) | Reads and writes commits, directory trees, files, symlinks, and submodule gitlinks over gRPC. |
| **Operation Store** | [OpStore](https://github.com/jj-vcs/jj/blob/v0.47.1/lib/src/op_store.rs) | [JjServerOpStore](../lib/src/op_store/mod.rs) | [SimpleOpStore](https://github.com/jj-vcs/jj/blob/v0.47.1/lib/src/simple_op_store.rs) | Reads and writes operation log entries and repository view snapshots on the server. |
| **Operation Heads** | [OpHeadsStore](https://github.com/jj-vcs/jj/blob/v0.47.1/lib/src/op_heads_store.rs) | [JjServerOpHeadsStore](../lib/src/op_heads_store.rs) | [SimpleOpHeadsStore](https://github.com/jj-vcs/jj/blob/v0.47.1/lib/src/simple_op_heads_store.rs) | Tracks, reconciles, and advances the repository's active tip operation IDs. |
| **Commit Index** | [IndexStore](https://github.com/jj-vcs/jj/blob/v0.47.1/lib/src/index.rs) | [JjServerIndexStore](../lib/src/index_store/mod.rs) | [DefaultIndexStore](https://github.com/jj-vcs/jj/blob/v0.47.1/lib/src/default_index/store.rs) | Syncs new commits from the shared project pool into `.jj/repo/index/` so revsets evaluate locally. |
| **Working Copy** | [WorkingCopy](https://github.com/jj-vcs/jj/blob/v0.47.1/lib/src/working_copy.rs) | [JjServerWorkingCopy](../lib/src/working_copy/mod.rs) | [LocalWorkingCopy](https://github.com/jj-vcs/jj/blob/v0.47.1/lib/src/local_working_copy.rs) | Materializes files on local disk while syncing the workspace's checked-out commit, trees, and sparse patterns to the server. |

Upstream's CLI runner drives async storage traits with a lightweight single-future executor (`pollster`) rather than a Tokio runtime. To pipeline HTTP/2 gRPC streams across that boundary, the [client runtime bridge](../lib/src/util.rs) maintains a shared background multi-thread Tokio runtime and pools one multiplexed HTTP/2 connection per server endpoint so parallel tree and file fetches share a single connection.

On the server side, jj-server links the same `jj_lib` crate alongside [in-process storage adapters](../server/src/jj_lib_adapters/mod.rs) backed directly by the server's database coordinator. Whenever concurrent writers create divergent operation heads, the server runs jj's native 3-way view merge directly against storage without round-tripping intermediate trees through a client.

### Client Commands and Workflows

The [custom CLI](../cli/src/commands/) adds a `jj server` subcommand family for remote repository lifecycle tasks while leaving everyday version control commands unchanged:

* **Initializing and Attaching Workspaces (`jj server init`):** Creates a local workspace backed by a remote JJ Server repository. Pass `--create` to allocate a new repository, `--project-id` to join a shared project pool, or `--repo-id` to attach to an existing repository. Everyday work then uses standard jj commands (`jj status`, `jj diff`, `jj new`, `jj describe`, `jj rebase`, `jj squash`, `jj undo`).
* **Cloning and Checking Out Revisions (`jj server clone`):** Creates a local workspace attached to an existing remote repository, reconciles divergent remote operation heads, and syncs the commit index. It materializes either the repository's latest tip or a requested revision (`-r <revision>`).
* **Inspecting Remote Workspaces (`jj server workspace`):** Lists workspaces registered against a remote repository across hosts (`list`), checks whether a workspace's recorded tree matches its commit (`status`), and removes retired sandbox records (`delete`).
* **Importing and Exporting Git History (`jj server import-git` and `jj server export-git`):** Imports a local or bare Git repository into JJ Server with identical 20-byte SHA-1 hashes and branch bookmarks. Exporting is read-only (`GetOpHeads` only, never mutating repository heads via `ReconcileOpHeads`) and materializes a remote repository's commits, trees, symlinks, submodules, and bookmarks back into a standard Git object directory.
* **Managing the Local Cache (`jj server daemon`):** Enables or disables routing through the per-user local caching proxy (`enable`, `disable`), reports L1 memory and L2 disk cache hit rates (`status`), and controls daemon lifecycle (`start`, `stop`, `clear-cache`).

### Life of a Command

Tracing a routine edit shows how the client, cache, and server cooperate. Suppose a developer initializes a workspace with `jj server init`, edits `src/lib.rs` on disk, and runs `jj describe -m "add parser"`:

1. **Loading and Reconciling the Repository Head:** At startup, the operation-heads backend asks jj-server for the repository's active head (routing through the local daemon when enabled). If only one head is active, the server returns it directly; if parallel writers produced sibling operation heads $[O_1, O_2]$, the server merges their views into $[O_3]$ first. The client then reads that operation and its view to learn the visible heads, bookmarks, and current `@` commit.
2. **Catching Up the Local Commit Index:** Next, the commit-index backend checks whether any new commits were added to the shared project pool since its last sync watermark, for example by a teammate, an agent sandbox, or a Git import. Any unseen commits are fetched in parent-first order and appended to `.jj/repo/index/` so local revset queries can traverse them; when the project graph is unchanged, zero commit fetches are needed.
3. **Snapshotting the Working Directory:** Before running `describe`, jj snapshots local filesystem edits into `@`. Comparing file `stat` metadata against `.jj/working_copy/` reveals that `src/lib.rs` changed; the client streams the modified file to jj-server to obtain its Git SHA-1 `FileId`, writes the updated ancestor directory `Tree` objects bottom-up, and writes a rewritten `@` commit carrying the same logical `ChangeId`.
4. **Publishing the Transaction:** `jj describe` writes a new commit with the `"add parser"` description and records the previous `@` snapshot as its predecessor. To commit in write-before-publish order, jj persists the updated `View` and `Operation` and advances the repository's active operation heads, or sends all three in one atomic `PublishOperation` RPC. Finally, it updates the workspace's commit, tree, and sparse checkout state in `WorkspaceService`.

### Server Storage, Hashing, and Operation Reconciliation

Placing stateless jj-server instances in front of storage centralizes canonical hashing, referential integrity checks, and lock-free operation-head coordination.

Clients send structured object fields on writes, plus optional raw Git headers during `import-git`, and the server's [hashing module](../server/src/hash_utils/mod.rs) computes and verifies canonical digests before storing immutable, insert-only records. Files, symlinks, submodule gitlinks, directory trees, and resolved commits use standard 20-byte Git SHA-1 digests via [gitoxide](https://github.com/GitoxideLabs/gitoxide) matching upstream `GitBackend` 1:1. Conflicted commits place `root_tree_id[0]` in Git's `tree` field alongside `jj:trees` and `jj:conflict-labels` headers, producing a distinct SHA-1 from `GitBackend`. Git tree hashes apply Git's trailing-slash directory rule, while stored tree entries stay sorted in `RepoPathComponent` UTF-8 order (`"foo" < "foo.rs"`) for binary search in `jj_lib`. Commit hashes omit jj's synthetic all-zero root parent and encode jj metadata in Git extra headers (`change-id`, `jj:trees`, `jj:conflict-labels`, and cryptographic signatures). `View` and `Operation` records hash to deterministic 16-byte SHA-1 prefixes over sorted, length-prefixed fields.

Commit graphs and raw file contents place different demands on storage. Commits, trees, views, and operation heads are small structured records that need atomic transactions and bounded scans, whereas file payloads are immutable byte streams that can span megabytes or gigabytes.

[CompositeStore](../server/src/store/mod.rs) separates persistence into `MetadataStore` and `BlobStore`. `MetadataStore` supports [in-memory maps](../server/src/store/memorystore/mod.rs), [WAL-mode SQLite](../server/src/store/sqlitestore/mod.rs) with pooled concurrent readers, [PostgreSQL](../server/src/store/postgresstore/mod.rs) using [postgres_schema.sql](../server/sql/postgres_schema.sql) (explicit `READ COMMITTED` transactions with narrow row locks and lock-free `commits.commit_xid` watermarks bounded by `pg_snapshot_xmin()`), and [Cloud Spanner and Spanner Omni](../server/src/store/spannerstore/mod.rs). `BlobStore` supports in-memory buffers, [local content-addressed files](../server/src/store/localblob.rs), [S3-compatible object storage](../server/src/store/s3blob/mod.rs) via pure-Rust AWS SigV4 signing, and [Cloud Storage](../server/src/store/gcsblob/mod.rs). Any blob backend can wrap under [replicated blob routing](../server/src/store/replicatedblob/mod.rs) for cross-region lag recovery, and all storage backends compile into one jj-server binary without Cargo feature flags. Before publishing any parent tree or commit, `CompositeStore` verifies child dependencies in batched queries and populates directory entries with file byte sizes. `DeleteRepository` removes a repository's views, operations, operation heads, and workspaces while preserving shared project objects. Cross-request in-process server caches are opt-in and disabled by default (`--server-project-cache-entries` and `--blob-cache-mb`, both defaulting to `0`). See [Cloud Spanner and Cloud Storage Architecture](spanner-and-gcs-design.md) for schema locality and cross-region consistency details.

When two clients start from operation $O_0$ and publish $O_1$ and $O_2$ in parallel via `UpdateOpHeads` or the atomic `PublishOperation` RPC, atomic per-repository transactions retain both sibling heads $[O_1, O_2]$ instead of failing or overwriting either client. On the next load, the [reconciliation engine](../server/src/reconcile_op_heads/mod.rs) serializes in-process callers for that repository and runs `jj_lib`'s 3-way view merge directly against storage using per-request caches scoped to that RPC. It then swaps the pinned head snapshot $[O_1, O_2] \to [O_3]$ via exact-head compare-and-swap (`ServerOpHeadsStore::with_expected_heads_for_project` backed by `compare_and_swap_op_heads_for_project`). When cross-branch commit rewrites or abandonments require client-side descendant rebasing, reconciliation returns `client_resolution_required` so the client resolves the sibling heads.

### Local Caching Daemon

Every CLI command is a short-lived process that reads commits, directory trees, views, and files in sequence; repeating cold network roundtrips across workspaces on the same machine adds avoidable latency over WAN links.

Enabling the per-user [local caching daemon](../daemon/) routes `BackendService`, `OpStoreService`, and `WorkspaceService` over a Unix domain socket on Linux and macOS, or secret-authenticated loopback TCP on Windows. On Unix, the daemon enforces `0700` permissions on its state and cache directories and `0600` permissions on its socket, lock files, runtime metadata, cached objects, and scope authorization markers. The client spawns the daemon on demand and falls back to direct HTTP/2 if the daemon is unavailable. Inside the daemon, a [two-tier cache](../daemon/src/cache/mod.rs) stores immutable content-addressed objects in a byte-bounded L1 in-memory LRU and an atomic L2 disk cache under `$XDG_CACHE_HOME/jj-server`. L1 defaults to 256 MiB (`--memory-cache-mb` / `JJ_SERVER_DAEMON_MEMORY_MB`), and L2 defaults to a 10 GiB disk quota (`--max-disk-cache-mb` / `JJ_SERVER_DAEMON_MAX_DISK_CACHE_MB`, or `jj server daemon start --max-disk-cache-mb`; `0` disables automatic eviction). Passing `--disable-disk-cache` (`JJ_SERVER_DISABLE_DISK_CACHE`) runs jj-server-daemon in RAM-only L1 mode for restricted tenants, avoiding disk cache directory creation and all L2 disk writes. When L2 usage exceeds the quota, a background LRU sweep evicts entries down to an 85% low watermark and prunes orphaned authorization markers, alongside manual pruning via `jj server daemon clear-cache`.

Concurrent cold misses on unary objects (`Commit`, `Tree`, `Symlink`, `View`, `Operation`) coalesce onto a single upstream fetch, whereas cold `ReadFile` misses stream from upstream without singleflight coalescing. Immutable backend objects (`Commit`, `Tree`, `Symlink`, `File`) are partitioned by `(server, project_id)` so sibling repositories share warm hits, while operation-log objects (`View`, `Operation`) are partitioned by `(server, repo_id)`. Cache lookups are also isolated per caller so separate credentials on the same host never share cached objects: for rotating OIDC and Kubernetes credentials, jj-server returns a verified stable caller key in response metadata, and the daemon caches that verified caller-key mapping in RAM with a bounded short-lived TTL so rotated tokens keep hitting the same warm L1 and L2 cache scope, while static Bearer tokens and older servers fall back to the raw authorization-header fingerprint. Mutable head and workspace transitions forward straight to jj-server over pooled HTTP/2 channels.

### Working Copies and Virtual Filesystems

[JjServerWorkingCopy](../lib/src/working_copy/mod.rs) delegates local file materialization, `stat` caching, and sparse-checkout evaluation to upstream's `LocalWorkingCopy` while syncing each workspace's checked-out commit, operation, root trees (preserving every side of a conflicted `Merge<TreeId>` checkout), and sparse patterns to [WorkspaceService](../server/src/workspace/mod.rs). If a workspace's `@` commit is rewritten from another machine or by an agent, the operation recorded in `.jj/working_copy/` diverges from the server's current view, allowing jj to detect the stale checkout and prompt `jj workspace update-stale`.

For large repositories where materializing files on disk is unnecessary, pairing `jj sparse set --clear` with [jj-vfs](https://github.com/jj-vcs/jj-vfs) mounts trees on demand over FUSE. Directory reads return inline file byte sizes so `stat()` and `ls -l` need no extra RPCs. Wide directories stream via cursor pagination, short commit prefixes resolve via primary-key range scans, and `ResolveChangePrefix` resolves change-ID prefixes via bounded ancestry walks scoped to a repository (`repo_id`) or explicit `visible_head_ids` with no project-wide change-ID index.

Server `ReadFile` serves native byte ranges from storage. Through jj-server-daemon, warm L1 hits slice blobs up to 4 MiB in memory, and warm L2 hits for larger blobs seek to the requested offset on disk without loading the file into RAM. Ranged cold misses (`offset > 0` or `max_bytes > 0`) forward `(offset, max_bytes)` straight to upstream without caching, whereas full cold misses stream chunks to the client while populating L1 up to 4 MiB and L2 up to the per-object cap (512 MiB, or the 85% disk-quota low watermark when smaller), passing larger blobs through uncached. On server uploads, `WriteFileStream` buffers payloads up to 4 MiB in memory under a 256 MiB server-wide streaming memory budget. Larger uploads, or uploads arriving when memory permits are exhausted, spill to temporary files on disk up to the 512 MiB per-stream cap before write-before-publish.

### Bridging JJ Server and Git

Teams can adopt JJ Server in stages without breaking existing Git history, CI pipelines, or code-review tools that reference Git commit SHAs.

Running `jj server import-git` invokes the [Git bridge](../lib/src/git_bridge/mod.rs), which walks multi-branch and merge commit graphs in topological parent-first order. It streams each unique file blob in 64 KiB frames, uploads symlinks and submodule gitlinks, preserves raw Git commit headers alongside `"git-sha1"` external IDs, and publishes local and remote branch bookmarks in one operation. Running `jj server export-git` is read-only: it reads repository heads via `GetOpHeads` only (never mutating state through `ReconcileOpHeads`) and reconstructs Git blobs, symlinks, submodule gitlinks, trees, commits, and branch refs, verifying every 20-byte SHA-1 digest so `git fsck --full` passes without hash translation. Bookmarks whose names are not valid Git branch names are skipped. See upstream's [Git Compatibility](https://docs.jj-vcs.dev/latest/git-compatibility/) guide for how jj represents bookmarks and conflicted commits in Git.

## Quality Attributes

### Data Integrity and Concurrency

Storing repository state in jj's append-only operation log eliminates `.lock` file races and corrupted working-copy indexes. Every mutation writes objects bottom-up (files and symlinks first, then directory trees, commits, views, and operations, and active operation heads last), while commits are insert-only once written. If a client or server crashes mid-command, unreferenced objects remain inert and active repository heads stay consistent.

### Security and Multi-Repository Isolation

Clients negotiate TLS (`https://`) with native root certificates, while jj-server itself serves plaintext HTTP/2 gRPC inside the pod or cluster and relies on a TLS-terminating ingress, load balancer, Identity-Aware Proxy tunnel, or service mesh in front of it for transport encryption. Across all gRPC services, [server authentication](../server/src/auth/mod.rs) supports constant-time static Bearer token rotation, async OIDC JWKS validation (`RS256` and `ES256`, with optional custom CA bundles and Agent Substrate actor claims), and Kubernetes `TokenReview`, while keeping health probes open for container orchestrators.

Read-only `worker-for-actor` credentials are limited to read RPCs. Enabling `--auth-enforce-actor-repo-suffix` confines OIDC actor tokens (tokens carrying the `actor.ate.dev` claim) so their repository-scoped mutations target only `<alnum>_<atespace>_<actorName>` repositories matching their `atespace` and `actorName` claims. This check does not isolate those repositories from other authenticated identities: OIDC tokens without `actor.ate.dev`, Kubernetes ServiceAccount tokens, and static Bearer tokens can still modify or delete them, and reads plus content-addressed project object writes remain permitted across verified callers in the same project in Milestone 1. `WriteCommit` records server-verified first-uploader `actor-sub` and optional `actor-uid` provenance in `Commit.external_ids` without altering canonical Git SHA-1 hashes, storing the raw verified OIDC `sub` claim or raw Kubernetes `TokenReview` `status.user.username` verbatim with no authenticator prefix. Independent projects on the same deployment keep disjoint commit graphs and per-project blob ownership records, so a caller in one project cannot read or probe whether another project holds a file hash.

### Scalability, Observability, and Latency

Stateless jj-server replicas scale horizontally in front of shared storage. They batch tree dependency checks into constant query rounds, stream large files in 64 KiB chunks, and sync client commit indexes incrementally from persisted watermarks instead of rescanning full history.

Enabling `--metrics-listen` (`METRICS_LISTEN`) starts an HTTP/h2c listener ([server/src/metrics.rs](../server/src/metrics.rs)) serving unauthenticated `/healthz`, JSON `/statz`, `/perfz` (plus loopback-only `POST /perfz/reset`), and Prometheus `/metrics` (`jj_server_*`) alongside authenticated `jj_server.v1.Admin` gRPC (failing closed on non-loopback binds without auth unless `--allow-unauthenticated` is set). The `/statz` endpoint reports cumulative commits, trailing 10-second commit rate, active workspaces, rolling RPC p50 and p95 latency, database transaction retries, reconciliation counts, and blob cache hits and misses.

### Testability

Hermetic integration suites under [cli/tests/](../cli/tests/) and [server/tests/](../server/tests/) exercise ephemeral servers, local Cloud Spanner and Cloud Storage emulators, concurrent multi-agent races, and Git `fsck` round-trips alongside `cargo xtask smoke` without external cloud credentials.

## Vision and Future Directions

> [!NOTE]
> The capabilities below describe planned evolutions beyond the current Milestone 1 implementation.

### Decoupling Internal Hashes for Prolly Trees and Tree Deltas

Using 20-byte Git SHA-1 digests as canonical `CommitId` and `TreeId` identifiers gives Milestone 1 zero-translation Git round-tripping, yet Git's flat Merkle tree format hashes a directory by concatenating every entry in that directory. Modifying a single file inside a 100,000-entry directory therefore re-serializes and re-hashes the entire directory manifest.

To support sub-linear wide-directory updates via content-defined prolly trees and compact tree deltas, JJ Server decouples its commit storage schema from Git's Merkle wire format. Object-ID columns use length-agile `BYTES(64)` keys, repository registration carries an explicit hash-algorithm selector, and `Commit.external_ids` maps VCS scheme names (`"git-sha1"`, `"git-sha256"`, `"perforce-cl"`) to external commit digests. Following [Mononoke](https://github.com/facebookexperimental/mononoke)'s Bonsai changesets and derived hash-mapping tables, commits authored over prolly trees or tree deltas can use internal JJ Server digests while recording imported VCS hashes at ingest or attaching derived Git hashes on export.

### Asynchronous Daemon Write Outbox and Push Invalidations

Today [jj-server-daemon](../daemon/) caches reads across memory and local disk and writes synchronously through to jj-server. Extending the daemon with a durable on-disk write outbox (`WorkLog`), background topological flushing, and server-pushed operation-head invalidations (`WatchRepo`) will hide WAN write latency during rapid local command chains and keep warm caches synchronized across machines.

### Server-Only Command Execution and Continuous VCS Bridges

Running rebases, squashes, and history rewrites directly inside jj-server for thin CLI clients and cloud coding agents avoids transferring intermediate trees to agent sandboxes, while continuous background Git and Perforce indexers will keep JJ Server synchronized with external hosts in near-real time.

### Fine-Grained Access Control and Agent Context (jj-meta)

Deployments can layer pluggable OAuth/OIDC identity providers and per-repository or path-level ACLs onto `MetadataStore`. An optional companion metadata plane (jj-meta) can also link commits, changes, and operations to agent prompts, reasoning traces, and verification results without altering commit hashes.
