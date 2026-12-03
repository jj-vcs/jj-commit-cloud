# CLI, Daemon, and Server Boundaries

## Summary

One stateless, native-Rust server (jj-server) built over `jj_lib` serves all three client environments. The CLI links `jj_lib` directly through upstream storage traits, while repository authority, mutable head updates, and ordering stay on jj-server.

* Workstations can opt into a per-user caching daemon (jj-server-daemon). Ephemeral containers and CI runners connect directly without a daemon, either with the full `jj_lib`-linked CLI or with the standalone thin workspace action client (jj-server-thin). Cloud IDEs and headless services talk to the `jj_server.v1.Workspaces` and `jj_server.v1.Admin` action API on jj-server.
* Milestone 1 ships the unified CLI with direct daemonless mode as the default, the stateless server (including in-process `jj_lib` high-level workspace actions with stateless `inline_changes`), the standalone thin action client (jj-server-thin), and a synchronous write-through daemon over Unix domain socket gRPC with bounded L1 RAM and optional owner-only L2 SSD caches.
* Milestone 2+ removes the legacy `WriteChanges` and `min_seq` wire-compatibility fields once demo callers move to stateless `inline_changes`, and adds narrow domain read endpoints with push invalidation, an optional unproven fail-open shared server read cache, and a measurement-gated asynchronous daemon work log.
* JJ Server rejects whole-command PTY proxies, typed gRPC command-delegation forks of the jj CLI, authoritative daemon databases, VFS magic control files, C++ FFI server hosting, Milestone 1 async write queues, and cross-RPC request state such as sequence numbers or in-memory write buffers.

## Context and Constraints

Process boundaries decide where `jj_lib` runs, what state stays local, and how each environment reaches JJ Server. Workstations run long sessions across sibling checkouts. Ephemeral coding-agent containers and CI runners run short in-cluster bursts and exit. Cloud IDEs and review services have no local checkouts.

The boundary design must avoid cold-start latency, unbounded daemon memory and lock contention, CLI-daemon wire skew, monolithic polling endpoints, and C++ FFI failures. JJ Server does not force a workstation daemon onto every environment. All three modes talk to one stateless server (see [System Design](../design.md)).

<!--
Diagram styling and update instructions:
- Compact Mermaid flowchart TD with rounded nodes, curvy basis arrows, storage cylinders, rounded subgraphs, and Light/Dark-adaptive translucent fills (no theme override): subtle blue (#4C7BD90F / #4C7BD9) for CLI/sandbox clients, dashed subtle blue for companion jj-vfs and Cloud IDE clients, soft violet (#8E6CC424 / #8E6CC4) for jj-server-daemon cache, solid indigo (#4051B5 / #6C7EE1) for Low-Level Storage API, dashed medium blue (#4C7BD924 / #4C7BD9) for planned M2+ Action API, medium-blue cylinder for Metadata, sky-blue cylinder (#2F9FDF24 / #2F9FDF) for Object Storage, airy tinted blue subgraph panels (#4C7BD908 / #4C7BD955), and #4C7BD9 arrows.
- Solid arrows show Milestone 1 paths; dotted arrows show direct fallback and planned hardening / Milestone 2+ paths.
- To update: edit node or edge declarations if process boundaries or milestone phasing change.
-->
```mermaid
%%{init: {"themeVariables": {"fontSize": "12px"}, "flowchart": {"curve": "basis", "nodeSpacing": 28, "rankSpacing": 44, "padding": 16, "subGraphTitleMargin": {"top": 6, "bottom": 16}}}}%%
flowchart TD
    classDef client fill:#4C7BD90F,stroke:#4C7BD9,stroke-width:1.5px,rx:10,ry:10;
    classDef companion fill:#4C7BD90A,stroke:#4C7BD9,stroke-width:1.5px,stroke-dasharray:5 4,rx:10,ry:10;
    classDef cache fill:#8E6CC424,stroke:#8E6CC4,stroke-width:1.5px,rx:10,ry:10;
    classDef server fill:#4051B5,stroke:#6C7EE1,stroke-width:1.5px,color:#FFFFFF,rx:10,ry:10;
    classDef planned fill:#4C7BD924,stroke:#4C7BD9,stroke-width:1.5px,stroke-dasharray:5 4,rx:10,ry:10;
    classDef metaStore fill:#4C7BD924,stroke:#4C7BD9,stroke-width:1.5px;
    classDef blobStore fill:#2F9FDF24,stroke:#2F9FDF,stroke-width:1.5px;

    subgraph Ws["Workstation"]
        Cli("jj CLI<br/>links jj_lib"):::client
        Vfs("jj-vfs<br/>FUSE mount"):::companion
        Daemon("jj-server-daemon<br/>L1 RAM + L2 Disk Cache"):::cache
        Cli -->|"Store RPCs (UDS)"| Daemon
        Vfs -->|"Store RPCs (M1)"| Daemon
        Vfs -.->|"Shared L2 Cache<br/>(Planned)"| Daemon
    end

    Sandbox("Ephemeral Container /<br/>Direct CLI Mode"):::client
    Thin("jj-server-thin / Cloud IDE /<br/>Headless Service"):::companion

    subgraph Server["jj-server"]
        StoreApi("Low-Level Storage API<br/>Batched Store RPCs"):::server
        ActionApi("Workspace Action API<br/>jj_server.v1.Workspaces & Admin"):::server
    end

    subgraph Data["Backing Stores"]
        Meta[("Transactional Metadata<br/>Cloud Spanner / Postgres / SQLite")]:::metaStore
        Blob[("Object Storage<br/>Cloud Storage / S3 / Disk")]:::blobStore
    end

    Daemon -->|"HTTP/2 gRPC"| StoreApi
    Cli -.->|"Direct / Fallback"| StoreApi
    Sandbox -->|"Direct gRPC"| StoreApi
    Thin -->|"HTTP/2 gRPC"| ActionApi
    StoreApi --> Meta
    StoreApi --> Blob
    ActionApi --> Meta
    ActionApi --> Blob

    style Ws fill:#4C7BD908,stroke:#4C7BD955,stroke-width:1.5px,rx:12,ry:12
    style Server fill:#4C7BD908,stroke:#4C7BD955,stroke-width:1.5px,rx:12,ry:12
    style Data fill:#4C7BD908,stroke:#4C7BD955,stroke-width:1.5px,rx:12,ry:12

    linkStyle default stroke:#4C7BD9,stroke-width:1.5px
```

## Decision

### Direct `jj_lib` Linkage in the CLI

Upstream `jj_cli` assumes process-wide ownership of stdio, environment variables, working directory, config loading, and signals. Proxying whole commands into a daemon requires invasive re-entrancy forks or per-command PTY workers, which still pay process startup and break editors, pagers, diff tools, TTY detection, raw-mode restoration, window resizes, and Ctrl-C or Ctrl-Z handling on Linux, macOS, and Windows.

Typed gRPC command delegation avoids PTY marshaling for non-interactive commands, but locks CLI, daemon, and wire schema into a permanent jj fork. Standard commands (`jj git`, `jj sign`, `jj sparse`, `jj workspace add`, `jj op abandon`, `jj util gc`) lag upstream, mid-mutation crashes need a separate outcome journal, and offline or daemon-down fallback breaks unless the CLI links `jj_lib` anyway.

The CLI links `jj_lib` directly through upstream storage traits (backend, operation store, operation heads store, commit index, and working copy) and keeps local Git support in one binary. This preserves upstream upgrades, interactive parity, and operation-log crash recovery.

Startup and RPC overhead stay low through three mechanisms. The CLI initializes its multi-thread Tokio runtime lazily and pools HTTP/2 channels. Milestone 1 adds coarse batched storage RPCs: single-RPC operation publishing (`PublishOperation`), multi-file inline uploads (`WriteFiles`), bottom-up `BatchWrite` (files, symlinks, trees, commits, and optional atomic `PublishOperation` in one synchronous RPC), batched tree validation, cursor-paginated tree reads, and watermarked commit listings. `UpdateWorkspace` remains a separate synchronous RPC in CLI commits because upstream `jj_lib` runs `LockedWorkingCopy::finish` only after `Transaction::commit` returns, and Milestone 1 keeps all writes synchronous. Planned hardening adds bounded ancestry streaming and streaming metadata prefetching. A planned opt-in agent-safe CLI profile (by alias, flag, or config env var) isolates dotfiles, disables pagers and editors, caps revset and diff output, selects Git-style conflict markers, and emits compact templates.

### Workstation Caching Daemon

Workstations run long sessions across sibling checkouts and reread the same immutable commits, trees, and files. Here jj-server-daemon acts only as a local read cache and optional future write buffer. Mutable head updates, workspace authority, and ordering stay on jj-server.

The daemon runs unprivileged per user over Unix domain socket gRPC on Linux and macOS, or secret-authenticated loopback TCP on Windows. Per-user execution inherits OS isolation without setuid binaries or container no-new-privileges failures. VCS control planes never use VFS magic files inside FUSE or userspace NFS mounts, which fail without direct I/O bypass.

The client bridge places `0600` sockets in `0700` state directories outside OS-swept temp paths, canonicalizes paths within POSIX limits (108 bytes on Linux, 104 bytes on macOS), and rejects symlinked state directories. It verifies peer UID and PID, and polls startup readiness up to a bounded deadline to survive session-logout cleanup.

CLI and daemon ship in one atomic package with wire-version negotiation and backward-compatible Protobuf evolution, preventing upgrade skew and idle-channel drops. On upstream or application errors it has already retried, jj-server-daemon attaches a retry-suppression marker so the CLI skips retries and avoids retry storms, while still retrying unmarked local socket drops across restarts. In Milestone 1, the daemon's HTTP/2 pool holds no daemon-owned credentials and forwards per-request auth headers over keepalive channels. Proactive credential refresh, plus sleep and network reconnect handling, lives in the client credential helper (or a planned daemon auth helper).

A bounded in-memory L1 LRU cache is the proven baseline. As an unvalidated Milestone 1 target, jj-server-daemon pairs L1 RAM with an optional persistent, content-addressed L2 SSD cache to avoid cold restarts and lower RAM pressure, while allowing RAM-only mode when tenant policy forbids disk persistence.

L2 uses content-addressed files or an embedded KV store rather than write-amplifying cluster rewriters. It publishes via atomic write-then-rename with umask-independent `0600` chmod inside `0700` directories, runs background LRU eviction under a disk quota, and coalesces unary cold misses with singleflight. Planned read optimizations add commit-cache ancestor pinning to immutable base commits, bounded TTL refresh, streaming metadata prefetching without file blobs, point-lookup metadata caches instead of monolithic workspace lists, and a separate LRU budget for ephemeral snapshot handles.

Cache isolation follows [Access Control](access-control.md), partitioning entries by upstream server, scope (project for immutable objects, repository for views and operations), and caller isolation key. In Milestone 1, commits, views, and operations stay per scope without commit write-through because commits carry unhashed predecessors and external IDs and reads must cache the authoritative first-writer commit. Tree, file, and symlink bytes deduplicate behind per-scope authorization markers. On OIDC and TokenReview RPCs, the server emits a verified stable caller key (`x-jj-server-caller-key` with `x-jj-server-caller-ttl-secs <= 30s`) so token rotation does not cold-start warm caches. Otherwise the daemon falls back to a SHA-256 auth-header fingerprint and never stores raw tokens on disk or trusts unverified local JWT claims.

Keying immutable blobs and trees by project and content hash lets the CLI, daemon, and [jj-vfs](https://github.com/jj-vcs/jj-vfs) share one single-owner L2 blob cache for FUSE passthrough without socket copies. Tree, file, and symlink RPCs carry optional `path` fields on `main` so within-project path-scoped read restrictions roll out without wire breaks (see [Access Control](access-control.md)). Shared caches sit behind per-request authorization, ownership checks, and audit logging, cache only successful responses (never permission-denied results, so newly granted callers succeed on the next try), and let restricted tenants disable disk caching.

### Direct Daemonless Mode

Ephemeral containers and CI runners execute short in-cluster bursts where daemon supervision adds lifecycle overhead for negligible latency gain. Direct daemonless mode is the Milestone 1 default on `main` (`JJ_SERVER_USE_DAEMON=0` or `jj server daemon disable`), trading warm local caches, persistent sessions, and push invalidations for zero daemon overhead, while workstations opt in via `JJ_SERVER_USE_DAEMON=1` or `jj server daemon enable`.

### High-Level Server Actions and Thin Action Client

Cloud IDEs, coding-agent sandboxes, review platforms, and headless services often avoid linking `jj_lib` locally or holding local `.jj/` checkouts. Stateless jj-server embeds `jj_lib` through in-process adapters to expose the `jj_server.v1.Workspaces` and `Admin` action API (`OpenWorkspace`, `WriteChanges`, `RunActions`, `Query`, `Checkout`, `CloseWorkspace`, `ReadTree`, `ReadBlob`, and repository admin RPCs) over the same storage coordinator and schema, avoiding sticky user affinity and failover deadlocks. `RunActions` and `Query` accept stateless `inline_changes` (referencing pre-uploaded `BackendService` blobs by `file_id` for large files) so edits need no cross-RPC staging state; legacy `WriteChanges` and `min_seq` fields return `UNIMPLEMENTED` on stateless replicas and are scheduled for removal in Milestone 2+.

To serve headless and agent environments without turning the jj CLI into a typed gRPC command-delegation fork, JJ Server ships a separate binary, [jj-server-thin](../../thin/), that links no `jj_lib` code and exposes a focused action-API command set (`open`, `sync`, `commit`, `describe`, `new`, `status`, `diff`, `log`, `query`, `checkout`, `rebase`, `merge`, `close`). Keeping jj-server-thin separate from jj preserves interactive upstream parity in the jj CLI and makes the server-executed boundary explicit. jj-server-thin tracks local edits with an `lstat` cache (plus a racy-mtime SHA-256 check) under `.jj-server-thin/state.json` and sends dirty files inline on `RunActions` or `Query` (pre-uploading files above 1 MiB through `BackendService.WriteFile`/`WriteFileStream` and referencing them by `file_id`), so commits finish in one stateless RPC with no background watcher daemon and no replica affinity.

In Milestone 2+, planned additions add a durable database-backed action queue for long-running work, narrow domain read RPCs with push invalidation (see [Oplog Reconciliation](oplog-reconciliation.md)), variable-size client caches, and server-side client version and rate-limit circuit breakers rather than monolithic aggregation RPCs.

High-level actions, event pipelines, and webhook handlers share centralized fail-closed authorization middleware closest to storage handlers (see [Access Control](access-control.md)). It enforces delegation intersection, workspace-to-repository membership, server-derived commit authority, cached compiled snapshots for future path ACLs, and least-privilege auth on every internal event endpoint. Each logical mutation has one transaction owner per caller, never parallel CLI and server writes. When the server owns a CLI-started mutation, the CLI refreshes its operation heads before the next command to preserve read-your-writes. Multi-step server actions stay atomic on failure, and interactive clients serialize outgoing per-workspace mutations.

Long-running actions (uploads, multi-step exports) hand off to a durable database-backed queue with resumable polling so rollouts and disconnects do not abort work. Mutational auth and path checks run synchronously before enqueueing. On terminal failure, the server remaps transient transport or timeout codes (`UNAVAILABLE`, `DEADLINE_EXCEEDED`) to a non-retryable code (such as `FAILED_PRECONDITION` or non-race `ABORTED`) matching client retry policy so polling stops replaying failed jobs, while preserving non-retryable `RESOURCE_EXHAUSTED` rejections.

### Asynchronous Daemon Writes

Asynchronous write-behind hides WAN latency, but shipping it early masks transaction, conflict, and VFS bugs behind work-log complexity. Milestone 1 keeps daemon writes synchronous write-through. Milestone 2+ adds an asynchronous rolling work log only once measured WAN write latency warrants it.

Before accepting or logging an async mutation, the daemon checks repository write permission synchronously so unauthorized writes fail immediately in the CLI. It flushes length-prefixed `0600` records before acknowledging writes, updates headers after flush, pins unflushed objects in memory and across replay, drains on shutdown, and compacts via atomic rename on restart. Pre-append deduplication of identical writes stops active record IDs from leaking and blocking truncation.

The flusher separates file uploads from metadata batches, flushes children before parents, tracks dependencies across in-flight and queued batches, and caps batches by object count and byte size. Files above a size threshold bypass batching and stream synchronously in bounded chunks without whole-file RAM buffering or hitting Protobuf's 2 GiB cap.

Foreground cancellation propagates into retries and database transactions. Once acknowledged, background flushers and cache refreshers detach from caller deadlines and cancellation while keeping auth identity and trace IDs. Remote actions (exports, cloud IDEs, sandbox teardown, reconciliation per [Oplog Reconciliation](oplog-reconciliation.md)) drain queued writes at a per-repository flush barrier and release read-cache locks during the flush. On permanent write failures, the daemon fails closed so no later operation can reference an unpersisted object. A daemon-wide fail-closed stop (blocking reads and writes) is the proven baseline. Per-repository on-disk quarantine with sync status and recovery commands is an unproven Milestone 2+ option that must preserve that guarantee, backed by bounded jittered retries and canonical status telemetry.

**Concrete scenario:** A developer enables jj-server-daemon on a workstation while running a coding agent in an ephemeral cloud container. The container runs direct daemonless commands over pooled HTTP/2 channels with zero daemon overhead, publishing to its isolated repository. On the workstation, the CLI reads shared immutable trees and blobs from L1/L2 cache while mutable head updates proxy to jj-server. Under Milestone 2+ async writes, exporting or opening a cloud IDE drains queued operation IDs at a per-repository flush barrier off read-cache locks, and permanent errors trigger fail-closed containment.

### Native-Rust Server

Hosting `jj_lib` inside a C++ server over FFI brings interop overhead, tight cooperative fiber-stack limits, panic-across-FFI aborts, manual C++ async lifetime bugs, and dual-language handler drift. Building jj-server natively in Rust over `jj_lib` removes all five.

Multi-tenant Rust servers wrap every `jj_lib` request in an isolated async task or unwind boundary wired to alerts so panics fail only that request. Untrusted inputs (malformed symlinks, bad configs, invalid revsets) return structured errors instead of panicking. Tree diffs, snapshotting, operation merges, and commit walks stay iterative under query complexity caps, and diagnostic logs or core dumps redact source payloads while keeping crash metadata.

Per-request caches dropped on RPC completion are the proven server baseline. In Milestone 2+, an optional shared cross-request read cache (Redis or a sharded cache tier) is an unproven way to shield daemonless containers and cloud IDEs from object-store tail latency. Because shared caches risk cross-tenant leaks and stale reads, any deployment must authorize every hit and never cross-serve principals or tenants. It must initialize without blocking, fail open, chunk large blobs, embed schema versions in keys, store only immutable bytes or lightweight handles (never stateful SDK readers), account for full object overhead, report shard load on completion rather than dispatch, and isolate batch CI or crawler pools from interactive pools.

The server checks workspace and repository quotas before allocation to avoid orphaned leaks, and isolates service-account quota pools from user pools with config-time scope validation. Over-limit rejections can cache for a short TTL (invalidated on deletion) so runaway retries fail fast, kept separate from auth and object caches. Per-user write quotas must match jj's auto-snapshotting rate (many intermediate commits, trees, views, and operations per change) rather than classic VCS commit rates.

On head convergence, callers retry only expected-heads races and fail other aborts, deadlines, quota rejections, and cancellations immediately. Servers separate transient errors from permanent rejections, preserve throttling codes across retries, sanitize every gRPC error to valid UTF-8, preserve structured error details across proxies, and propagate cancellation into database transactions so proxy resets cannot replay competing writes. Resumable streams advance tokens only after consumer callbacks succeed.

Async daemon deployments track write-to-flush latency as their SLO. Multiplexed server metrics slice by action with distinct-user cardinality gating. The CLI sends local telemetry over the daemon socket without blocking exit, and refuses telemetry destinations configured in repo-local files.

### Stateless Request Handling

Every jj-server RPC must be self-contained so any replica can serve any request. Cross-RPC request or session state that affects correctness is forbidden, including server-side sequence numbers, in-memory per-workspace write buffers, and handlers that block waiting for an earlier RPC to arrive.

For example, a "write then act" protocol where the client pipelines `WriteChanges(seq=N)` and `RunActions(min_seq=N)` and the server pauses the action in `wait_for_seq` until an in-memory per-workspace buffer applies sequence `N` breaks under per-request load balancing. It requires replica affinity and loses buffered edits on restarts or rollouts.

Bundle dependent data into one request when it is small, such as inlining small file changes in an action RPC. When work must span calls, persist dependencies in durable storage first (content-addressed blobs, or a planned Milestone 2+ durable database-backed queue keyed by request) so any replica can serve the next call. Order dependent writes on the client and let the server verify existence so missing dependencies fail fast instead of waiting. Bounded, non-authoritative process-local state that any replica can drop or rebuild without affecting correctness is allowed: connection pools, prepared-statement caches, metrics, in-flight singleflight deduplication, short-TTL auth and JWKS caches, rate limiters, and opt-in authorized read caches (per-request by default per [Access Control](access-control.md)).

## Considered Options and Trade-Offs

| Option | Strengths | Drawbacks | Status |
| :--- | :--- | :--- | :--- |
| Direct `jj_lib` CLI linkage + stateless native-Rust server + caching daemon | Upstream parity, one binary for Git and JJ Server, op-log recovery, stateless scaling | Startup and UDS RPC overhead require lazy Tokio runtime and batched RPCs | Chosen |
| Whole-command PTY forwarding proxy | Single local RPC per command, daemon owns index | Invasive `jj_cli` re-entrancy or per-command spawn, brittle cross-platform TTY, editor, pager, and signal handling | Rejected |
| Typed gRPC command-delegation CLI fork | Avoids PTY marshaling for non-interactive output | Permanent jj fork, missing subcommands, needs outcome journal, breaks offline or daemon-down fallback | Rejected |
| Authoritative local database in daemon | Offline mutations without server contact | Second diverging commit storage authority complicates multi-machine convergence | Rejected |
| VFS magic control files for daemon IPC | Reuses existing filesystem mount path | Breaks without direct I/O bypass (userspace NFS), couples VCS commands to mount state | Rejected |
| C++ server embedding `jj_lib` over FFI | Reuses legacy C++ server frameworks | FFI overhead, fiber-stack limits, panic aborts, async lifetime bugs, dual-language drift | Rejected |
| Milestone 1 async write-behind daemon | Hides WAN write latency early | Masks transaction, conflict, and VFS bugs behind work-log complexity before measuring WAN latency | Rejected |
| Cross-RPC request state (sequence numbers, in-memory write buffers) | Lets clients pipeline dependent RPCs without client-side ordering | Needs replica affinity, loses buffered state on restart or rollout, breaks per-request load balancing | Rejected |

## Current Implementation vs. Planned Evolution

**On `main` today (Milestone 1):**

* **CLI and batched RPCs:** Links `jj_lib` via upstream storage traits with `jj server` commands and local Git support. Includes `PublishOperation`, `WriteFiles`, `BatchWrite` (with optional atomic `PublishOperation`), batched tree validation, cursor-paginated tree reads, watermarked commit listings, and optional `path` on file and symlink RPCs over a lazy Tokio runtime and pooled HTTP/2 channels. Standard `jj_lib` CLI commits coalesce small files (up to 1 MiB), symlinks, trees, commits, views, operations, and head updates into synchronous `BatchWrite` RPCs via `WriteBatcher` (enabled by default in `StoreFactoriesExt`, opt-out via `JJ_SERVER_BATCH_WRITES=0`, with `UNIMPLEMENTED` fallback). jj-server-daemon proxies `WriteFiles` and `BatchWrite` synchronously, writing files, symlinks, size-complete trees, views, and operations through to local cache only after upstream succeeds while skipping commit write-through.
* **Daemon routing and transport:** Direct daemonless default (`JJ_SERVER_USE_DAEMON=0` or `jj server daemon disable`) and opt-in daemon (`JJ_SERVER_USE_DAEMON=1` or `jj server daemon enable`). Canonicalized, POSIX-length-checked `0600` Unix socket in a `0700` state directory (or secret-authenticated loopback TCP on Windows), auto-spawn, symlink rejection, peer UID/PID checks, `x-jj-server-daemon-wire-version` negotiation, readiness polling, and direct HTTP/2 fallback. Writes proxy synchronously over keepalive channels with no daemon-owned credentials. Workspace RPCs pass through uncached.
* **Daemon L1/L2 cache:** 256 MiB L1 RAM LRU (4 MiB admission cap) and optional atomic, umask-independent `0600` L2 disk CAS under `$XDG_CACHE_HOME/jj-server` (`0700` dirs, 10 GiB default quota with background LRU eviction, 512 MiB per-object spool cap, 64 KiB streaming, `--disable-disk-cache`, `jj server daemon clear-cache`).
* **Daemon cache isolation:** Partitioned by server URL, namespace ID, and verified caller isolation key (`x-jj-server-caller-key` on OIDC/TokenReview auth, else SHA-256 auth-header fingerprint), no raw tokens on disk. Commits, views, and operations stay per scope without commit write-through. Trees, files, and symlinks deduplicate behind per-scope auth markers.
* **Server resilience, workspace actions, and observability:** Stateless jj-server linking `jj_lib` in-process for operation-head reconciliation and `jj_server.v1.Workspaces`/`Admin` high-level actions (`OpenWorkspace`, `RunActions`, `Query`, `Checkout`, `CloseWorkspace`, `ReadTree`, `ReadBlob`, honoring `ReconcileKillSwitch`, syncing `MetadataStore`'s `Workspaces` table, and enforcing `CommitTokenScope` on `Checkout`, `ReadTree`, and `ReadBlob`). `RunActions` and `Query` accept stateless `inline_changes` (up to 1 MiB per inline file, 100 MiB total, and 10,000 entries per request; larger files are pre-uploaded through `BackendService.WriteFile`/`WriteFileStream` and referenced by `file_id`), so one-round-trip commits need no cross-RPC server state or replica affinity. `WriteChanges` and `min_seq` exist only for wire compatibility with the demo thin client and return `UNIMPLEMENTED` on stateless replicas. Includes request-wide panic unwind boundaries, UTF-8 gRPC error sanitization, RPC deadline propagation, centralized Bearer/OIDC/TokenReview/commit-token auth, and `/healthz`, `/statz`, `/perfz`, and `/metrics` endpoints.
* **Standalone thin action client (jj-server-thin):** Separate jj-server-thin binary ([thin/](../../thin/)) speaking `jj_server.v1.Workspaces` and `BackendService` without linking `jj_lib`, using an owner-only `.jj-server-thin/state.json` stat cache (`0700`/`0600`, no tokens on disk), 256 MiB configurable gRPC message limits, and single-RPC stateless `inline_changes` on `RunActions`/`Query` with large-file pre-upload.

**Planned evolution (Hardening and Milestone 2+):**

* **Hardening:** Daemon retry-suppression markers, bounded TTL refresh, commit-cache ancestor pinning, point-lookup metadata caches with separate snapshot-handle LRU budgets, proactive credential refresh with sleep and reconnect handling, bounded ancestry streaming, streaming metadata prefetching, single-owner L2 blob sharing for jj-vfs FUSE passthrough, and the opt-in agent-safe CLI profile.
* **Milestone 2+ server:** Remove the legacy `WriteChanges` and `min_seq` fields once demo callers move to the stateless `inline_changes` path; add a durable DB-backed action queue with terminal retryable-error remapping, narrow domain read RPCs with push invalidations, optional unproven fail-open shared cross-request read cache (per-hit auth, no cross-tenant serving), auto-snapshot-sized pre-side-effect quotas with separate short-TTL quota negative caching, isolated service-account pools, and panic-unwind alerts.
* **Milestone 2+ async daemon writes (measurement-gated):** Rolling work log with synchronous pre-enqueue write-permission checks, pre-append deduplication, count and byte batch caps, chunked large-file bypass, detached background deadlines, per-repository flush barriers, and fail-closed containment (per-repository on-disk quarantine is an unproven option).

## Non-Negotiable Invariants

* **DO** link `jj_lib` in the CLI through upstream storage traits and keep repository authority, head ordering, and reconciliation on stateless jj-server instances.
* **DO** support direct daemonless mode for ephemeral containers, CI runners, and fallback alongside the per-user workstation daemon.
* **DO** ship CLI and daemon atomically with backward-compatible Protobuf evolution and, from Milestone 1, wire-version negotiation (`x-jj-server-daemon-wire-version`).
* **DO** mark upstream or application errors already retried by jj-server-daemon (once daemon retries land) so the CLI retries only local socket drops, and retry only expected-heads races on head convergence.
* **DO** enforce, when local daemon transport and disk caching are enabled, owner-only `0700`/`0600` permissions (umask-independent in Milestone 1+), atomic write-then-rename L2 publication, and single-owner L2 sharing with jj-vfs once added.
* **DO** partition local cache keys identically for writers and readers by server, scope, and caller isolation key (verified caller isolation key in Milestone 1+, using `x-jj-server-caller-key` when emitted or SHA-256 auth-header fingerprint fallback).
* **DO** run authorization, ownership checks, and audit logging ahead of every shared cache, never cross-serve principals or tenants, and keep `path` on tree RPCs (plus optional `path` on file and symlink RPCs in Milestone 1+).
* **DO** keep Milestone 1 daemon writes synchronous write-through, and gate Milestone 2+ async work logs on measured WAN latency.
* **DO** enforce, in any Milestone 2+ async daemon queue: synchronous pre-enqueue write-permission checks, pre-append deduplication, count and byte batch caps, chunked large-file bypass, per-repository flush barriers off read-cache locks, detached background deadlines with foreground cancellation propagation, and fail-closed containment preventing references to unpersisted objects.
* **DO** keep server `jj_lib` walks iterative. As Milestone 1 and 2+ resilience and quota layers land, wrap `jj_lib` in panic unwind boundaries, sanitize gRPC errors to valid UTF-8 after truncation, and validate quotas before allocation with isolated service pools and separate short-TTL quota negative caches.
* **DO NOT** proxy CLI commands over a PTY, fork jj behind typed gRPC delegation, run an authoritative database in jj-server-daemon, build VCS control planes on VFS magic files, or embed `jj_lib` in a C++ server over FFI.
* **DO NOT** keep correctness-critical cross-RPC state on jj-server, including server-side sequence numbers, in-memory per-workspace write buffers, or handlers that wait for another RPC (such as `WriteChanges(seq=N)` followed by `RunActions(min_seq=N)` blocking in `wait_for_seq`). Bundle small dependent data into one RPC, or persist it in durable storage first and verify existence so missing dependencies fail fast.
* **DO NOT** store raw bearer tokens on disk, key long-lived or server caches by rotating tokens, or trust unverified local JWT claims.
* **DO NOT** place shared caches ahead of authorization or audit checks, cache permission-denied results in object caches, or mix quota negative caches with authorization.
* **DO NOT** buffer whole large files in daemon RAM, inherit caller deadlines into background flush or cache-refresh loops, silently drop failed acknowledged async writes, or accept telemetry destinations from repo-local config files.
