# Roadmap

JJ Server is under active development. The matrix below tracks what runs on main today, what is in progress, and what is planned. Status reflects current code and design documents without target dates.

Status labels:

* **Available:** Implemented on main today.
* **In progress:** Changes being prepared or reviewed.
* **Planned:** Designed or directional work not yet implemented.

## Feature Matrix

| Feature | Status | Summary |
| :--- | :--- | :--- |
| [Multi-backend metadata and blob storage](#multi-backend-metadata-and-blob-storage) | Available | One server binary with SQLite, PostgreSQL, Cloud Spanner, local disk, S3-compatible, and Cloud Storage drivers |
| [Projects, repositories, and lock-free reconciliation](#projects-repositories-and-lock-free-reconciliation) | Available | Isolated projects, shared commit pools, additive multi-head publishing, and server-side 3-way view merges |
| [PostgreSQL write-path performance](#postgresql-write-path-performance) | Available | Prepared statements, single-statement CTE writes, and a shared project advisory lock during repository registration |
| [Synchronous request batching](#synchronous-request-batching) | Available | Batched WriteFiles and BatchWrite RPCs between the CLI, daemon, and server |
| [Storage lifecycle, quotas, and large-scale tree formats](#storage-lifecycle-quotas-and-large-scale-tree-formats) | Planned | Pre-allocation quotas, soft delete, reachability GC, obliteration, tree deltas, and chunked trees |
| [Unified jj CLI and mountless direct mode](#unified-jj-cli-and-mountless-direct-mode) | Available | Custom jj binary with `jj server` commands and direct HTTP/2 gRPC access without FUSE or a daemon |
| [Local caching daemon](#local-caching-daemon) | Available | Per-user L1 memory and L2 disk read cache with background LRU eviction and caller isolation |
| [Asynchronous daemon writes and push invalidations](#asynchronous-daemon-writes-and-push-invalidations) | Planned | Durable write outbox with background flushing and server-pushed operation-head invalidations |
| [Server-side workspace actions API](#server-side-workspace-actions-api) | Available | High-level jj_server.v1 Workspaces and Admin services, stateless inline changes, ReadTree and ReadBlob, and commit-scoped read tokens |
| [Standalone thin client](#standalone-thin-client) | Available | Lightweight jj-server-thin binary backed by server-side workspace actions |
| [Virtual filesystems (jj-vfs)](#virtual-filesystems-jj-vfs) | Planned | Companion Linux FUSE virtual working copies with shared local blob caching |
| [Edge blob caching](#edge-blob-caching) | Planned | HTTP edge caching for immutable blobs, distributed caches, and signed resumable uploads |
| [Agent-safe CLI profile](#agent-safe-cli-profile) | Planned | Opt-in CLI profile with isolated config, disabled pagers and editors, and bounded output |
| [Git import and export](#git-import-and-export) | Available | Lossless `jj server import-git` and read-only `jj server export-git` with SHA-1 parity |
| [Continuous Git bridge and SHA-256](#continuous-git-bridge-and-sha-256) | Planned | Continuous background Git sync, mirror export, and SHA-256 external-ID mapping |
| [Authentication, provenance, and project isolation](#authentication-provenance-and-project-isolation) | Available | Bearer, OIDC JWKS, and Kubernetes TokenReview auth, first-writer provenance, and per-project blob isolation |
| [Fine-grained ACLs, audit logs, and approval gates](#fine-grained-acls-audit-logs-and-approval-gates) | Planned | Non-versioned repository ACLs, path restrictions, scoped revision-pinned tokens, audit logs, and server policy gates |
| [Packaging, deployment, and observability](#packaging-deployment-and-observability) | Available | Container images, a Compose file, Kubernetes manifests, `cargo xtask`, migration mode, and Prometheus metrics |
| [Companion services and agent context](#companion-services-and-agent-context) | Planned | Decoupled code review, build and web console services, and optional jj-meta context storage |

## Feature Details

### Multi-backend metadata and blob storage

A single jj-server binary compiles every storage driver with no Cargo feature flags and chooses drivers at runtime. Metadata runs on in-memory maps, WAL-mode SQLite, PostgreSQL 17 under explicit READ COMMITTED row locking, or native GoogleSQL [Cloud Spanner](https://cloud.google.com/spanner) (including Spanner Omni). File contents live in memory, on local disk, in S3-compatible object storage (such as Amazon S3, MinIO, or Cloudflare R2), or in [Cloud Storage](https://cloud.google.com/storage), with optional cross-region origin fallback when blob replication lags. Persistent blob drivers support native byte-range reads and bounded streaming upload spills. See [System Design](design.md) and [Data Model](data-model.md).

### Projects, repositories, and lock-free reconciliation

Storage separates projects, repositories, and workspaces so one deployment can host unrelated codebases alongside shared pools of commits, trees, symlinks, and files. Concurrent writers append operation heads without client-side or repository-wide write locks, and jj-server converges sibling heads in stateless compare-and-swap reconciliation using jj's 3-way view merge. Workspaces sync their checked-out commit, conflicted trees, and sparse patterns to the server, repository deletion removes repository state without touching shared project objects, and large fleets can disable project-wide commit sync when isolating repositories. See [Design Decisions](decisions/README.md).

### PostgreSQL write-path performance

The PostgreSQL metadata store caches prepared statements per connection, collapses single-batch writes into single prepared CTE statements, uses `= ANY` for batch lookups, skips redundant `SET LOCAL statement_timeout` roundtrips near the session default, and takes a shared project advisory lock during repository registration to reduce contention. These optimizations keep the existing READ COMMITTED concurrency model and schema invariants intact.

### Synchronous request batching

WriteFiles and BatchWrite RPCs connect the CLI, the local caching daemon, and jj-server. A synchronous WriteBatcher in jj-server-lib packs small object writes into bounded batches to cut per-object network roundtrips during working-copy snapshots while preserving write-before-publish ordering, per-batch byte caps, and fallback to individual RPCs.

### Storage lifecycle, quotas, and large-scale tree formats

Future storage work covers pre-allocation quotas, soft-delete holds before cleanup, reachability-based garbage collection, selective obliteration through physical blob indirection without rewriting immutable hashes, and moving views to project scope. Read and query scaling adds bounded ancestry lists, per-commit modified-path indexes, and opt-in bounded-staleness reads on immutable objects. For wide directories and large binaries, JJ Server's length-agile object keys and commit external-ID map prepare for one-hop pending-tree deltas, chunked or prolly-tree directory nodes, and content-defined chunking gated on telemetry.

### Unified jj CLI and mountless direct mode

The custom jj binary links unmodified upstream jj libraries through upstream storage and working-copy factories and adds the `jj server` subcommand family (`jj server init`, `jj server clone`, `jj server workspace`, `jj server daemon`, `jj server import-git`, `jj server export-git`) while keeping ordinary local Git repositories working unchanged. Direct daemonless HTTP/2 gRPC mode is the default, allowing containers and hardened sandboxes without FUSE privileges or background daemons to hydrate and snapshot working copies against jj-server.

### Local caching daemon

The optional per-user jj-server-daemon caches immutable commits, trees, symlinks, files, views, and operations over a Unix domain socket on Linux and macOS, or authenticated loopback TCP on Windows. It pairs a byte-bounded L1 in-memory LRU with an optional L2 content-addressed disk cache under owner-only permissions, runs background LRU eviction under a disk quota, supports RAM-only mode, coalesces concurrent cold unary reads, and isolates cache entries by upstream server, scope, and verified caller identity.

### Asynchronous daemon writes and push invalidations

Today jj-server-daemon forwards writes inline, waiting for jj-server before returning. Once measured WAN write latency justifies the added complexity, a durable on-disk write outbox will flush objects in topological order in the background, enforce per-repository flush barriers before remote actions or exports, and fail closed on permanent errors. Server-pushed operation-head invalidations will keep warm caches current across machines.

### Server-side workspace actions API

The high-level jj_server.v1 Workspaces and Admin gRPC services provide ReadTree and ReadBlob endpoints, stateless inline working-copy changes, opt-in in-memory RepoCache acceleration, authenticated Admin RPCs on the metrics listener, commit-scoped read tokens, and per-project service-account allowlists. Running mutations and tree reads inside jj-server lets hosted IDEs, automation, and thin clients inspect files and perform workspace operations without materializing a local checkout.

### Standalone thin client

The jj-server-thin binary provides a standalone thin client built on the jj_server.v1 Workspaces API and stateless inline changes without linking jj-lib or running a background watcher. It serves lightweight environments that need remote repository and workspace operations without shipping the full jj binary.

### Virtual filesystems (jj-vfs)

The companion project [jj-vfs](https://github.com/jj-vcs/jj-vfs) is building on-demand virtual checkouts backed by JJ Server so large trees mount without downloading untouched files. On Linux, the planned FUSE transport uses the low-level inode API with background write flushing and can share a single-owner L2 blob cache with jj-server-daemon. See the jj-vfs repository for platform support and virtual filesystem details.

### Edge blob caching

Blobs are stored as immutable content-addressed objects with immutable Cache-Control headers so HTTP edge caches can serve repeated large-file reads close to clients. Future storage work pairs edge caching with chunked distributed caches and signed resumable uploads while keeping authorization ahead of cache hits.

### Agent-safe CLI profile

An opt-in agent-safe CLI profile (enabled by alias, flag, or environment variable) will isolate dotfiles, disable pagers and editors, cap revset and diff output, select Git-style conflict markers, and emit compact templates for non-interactive callers.

### Git import and export

`jj server import-git` imports local or bare Git repositories in topological order, preserving 20-byte Git SHA-1 hashes, raw commit headers, symlinks, submodule gitlinks, and branch bookmarks. `jj server export-git` runs read-only against repository heads and reconstructs a standard Git repository that passes `git fsck --full`.

### Continuous Git bridge and SHA-256

Background Git indexers and mirror sync will synchronize JJ Server with external Git hosts in near-real time, replacing manual CLI imports and exports. JJ Server's length-agile storage keys and commit external-ID map also prepare for Git SHA-256 support alongside derived Git hash mapping on export.

### Authentication, provenance, and project isolation

jj-server supports constant-time static Bearer token rotation, async OIDC JWKS validation, and Kubernetes TokenReview with an optional ServiceAccount allowlist, plus optional actor-repository suffix enforcement. On commit writes, the server strips client-supplied provenance keys and stamps verified first-writer identity into commit external IDs without altering canonical Git hashes. Every object read verifies project ownership ahead of caching so unrelated projects never share visibility even when file bytes deduplicate in object storage.

### Fine-grained ACLs, audit logs, and approval gates

Future access control adds non-versioned repository ACLs stored outside the operation log so `jj undo` and `jj op restore` cannot revert revocations, optional within-project path restrictions backed by path-bound ownership tables, and audit logging ahead of every cache hit. Multi-actor governance adds dual-identity delegated authorization, short-lived revision-pinned capability tokens (read, write-draft, approve, submit) that generalize commit-scoped read tokens to mutations and policy checks, and deterministic server-side approval gates.

### Packaging, deployment, and observability

The repository ships a multi-target Dockerfile (including a self-contained try container), a Compose file for Docker and Podman, Kubernetes manifests for SQLite, PostgreSQL, Cloud Spanner, and multi-region setups, a `cargo xtask` automation driver, and a migrate-only startup mode for schema migration jobs. Enabling the metrics listener exposes health checks, JSON runtime stats, phase-timing endpoints, and Prometheus metrics for commits, RPC latency, transaction retries, reconciliation, and cache activity. See [Developer and Deployment Guide](development-and-deployment.md), [Running on PostgreSQL and S3-Compatible Storage](postgres.md), and [Running on Google Cloud](google-cloud.md).

### Companion services and agent context

Core crates stay focused on version control storage and operations. Decoupled companion services will connect to JJ Server over read-only gRPC and keep their own state in separate databases, covering code review (pointing stable review IDs at immutable commit IDs in separate typed tables), build and web console services, and an optional context metadata plane (jj-meta) linking commits, changes, and operations to agent prompts, reasoning traces, and verification results without altering commit hashes.
