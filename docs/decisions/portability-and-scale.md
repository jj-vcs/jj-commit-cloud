# Storage Portability, Container Workflows, and Swarm Scale

## Summary

JJ Server compiles every storage driver into one jj-server binary with no Cargo storage feature flags, so operators pick backends at runtime and inactive drivers cannot rot.

* On `main` (Milestone 1), the binary includes in-memory, WAL-mode SQLite, PostgreSQL 17, and native GoogleSQL Cloud Spanner metadata backends alongside in-memory, local disk, Cloud Storage, SigV4 S3, and `ReplicatedBlobStore` blob backends.
* Cloud Spanner uses native GoogleSQL APIs rather than a PostgreSQL wire proxy. In Milestone 1, PostgreSQL 17 runs `READ COMMITTED` with narrow row locks and jittered retries instead of blanket `SERIALIZABLE`.
* Milestone 1 stores whole-file blobs with byte-range reads and bounded upload spills. Content-defined chunking stays gated on telemetry.
* Sandboxed containers hydrate working copies directly over gRPC on `main`, while workstation Linux FUSE in [jj-vfs](https://github.com/jj-vcs/jj-vfs) is a planned companion transport.
* Swarms rely on stateless wide IDs, fail-closed auth, and Milestone 1 metrics plus cross-repo indexing opt-out. Quotas, soft-delete, and reachability-based GC remain planned, and build or console services stay outside core crates.

## Context and Constraints

One codebase must serve self-hosted clusters (PostgreSQL 17 with S3, MinIO, or Cloudflare R2), local single-binary setups (SQLite and local disk), and multi-region fleets (Cloud Spanner or Spanner Omni with Cloud Storage). Cargo feature gates let inactive drivers drift, and PostgreSQL wire proxies such as PGAdapter hide Spanner interleaving, batching, and transaction controls.

Client runtimes impose opposite filesystem limits. Sandboxed containers (gVisor, seccomp) strip `CAP_SYS_ADMIN` and set `PR_SET_NO_NEW_PRIVS`, disabling setuid on fusermount3 so unprivileged FUSE mounts fail with `EPERM` unless the host pre-opens the FUSE device. Container memory snapshots reject external volumes, and restricted egress blocks node-local daemons. On workstations and multi-million-file monorepos, full-tree copies exhaust memory and slow startup.

Past 1,000 concurrent coding agents, deployments hit *O*(*N*<sup>2</sup>) cross-repo indexing fan-out, sequential ID hotspots, and PostgreSQL Serializable Snapshot Isolation (SSI) predicate-lock aborts across disjoint repositories. They also face unbounded upload RAM, quota retry storms, and Linux D-state hangs when FUSE writes stall on remote retries.

## Decision

### One Binary With All Storage Drivers

Cargo feature flags let inactive drivers break silently. JJ Server compiles every storage driver into one binary with zero Cargo storage feature flags. On `main` (Milestone 1), `CompositeStore` pairs four `MetadataStore` drivers (Spanner, PostgreSQL 17, SQLite, in-memory) with four `BlobStore` drivers (Cloud Storage, S3-compatible, local disk, in-memory) and optional `ReplicatedBlobStore`.

Operators select backends at runtime with `--store-type`. In Milestone 1, `--store-type=spanner` and `--store-type=postgres` require a blob flag (`--blob-store`, `--gcs-bucket`, `--s3-bucket`, or `--blob-path`) so durable metadata cannot pair with an unintended blob store, while keeping bucket and path auto-detection. CI is targeted to test every compiled driver against one typed trait contract as backends land (see [Storage](storage.md)).

Handler and CLI end-to-end tests run against a real jj-server stack, not mocked gRPC or store stubs, with isolated per-test `project_id`, `repo_id`, and workspace namespaces. `MemoryMetadataStore` works for fast protocol, CLI, and daemon tests. SQL DDL, Spanner staging or batching, PostgreSQL lock modes or retries, SQLite WAL behavior, and blob preconditions must be tested against the real engine (Spanner Emulator, PostgreSQL 17, or SQLite). Parameterized contract tests target all compiled backends and direct/daemon client paths. Unit TTL and backoff tests use virtual clocks, while subprocess daemon tests use real clocks with drain barriers.

### Native Cloud Spanner GoogleSQL

PGAdapter, Spanner's PostgreSQL wire proxy, hides parent-child interleaving, traps Spanner retry runners behind proxy replay limits, and forces a separate PostgreSQL-dialect DDL. That dialect lacks both GoogleSQL interleaving and `BYTES(64)` arrays and native PostgreSQL 17 `COLLATE "C"` and `FOR NO KEY UPDATE` semantics.

On `main`, the Spanner backend calls native Cloud Spanner GoogleSQL APIs directly across Cloud Spanner, Spanner Omni, custom endpoints, CA/mTLS credentials, and the Spanner Emulator. Direct GoogleSQL keeps parent-child interleaving (`TreeEntries` in `Trees`, `Workspaces` in `Repositories`), native arrays, lock-free single-use reads, serializable read-write transaction runners, and binary range prefix scans over `BYTES(64)` keys (see [Cloud Spanner and Cloud Storage Architecture](../spanner-and-gcs-design.md)).

Direct APIs also separate transaction modes under Spanner's 80,000-cell mutation ceiling. Because the Milestone 1 schema interleaves children under parent tree rows, wide trees above 4,000 entries or 8 MiB of estimated mutations stage the parent row with an insert-only `Ready = FALSE` mutation (ignoring `AlreadyExists` so `Ready` transitions monotonically `FALSE -> TRUE` and never hides an already-ready tree), stream bounded chunks in serializable read-write transactions (`run_rw_tx`), and flip `Ready = TRUE` on the final batch. This staging approach is unproven and is an alternative to children-first writes without parent-existence constraints (committing entries before the parent tree row). Repository deletion drains up to 5,000 child rows per bounded serializable read-write batch.

### PostgreSQL 17 Concurrency

Blanket `SERIALIZABLE` isolation on PostgreSQL 17 triggers false-positive `40001` aborts during multi-agent bursts. PostgreSQL SSI tracks page- and index-level SIReadLock predicates across unrelated repositories sharing B-tree pages, whereas Cloud Spanner runs serializable transactions without index-page false positives.

In Milestone 1, the PostgreSQL metadata store runs mutable transactions under `READ COMMITTED` with narrow row locks. The storage coordinator keeps content-addressed writes idempotent and lock-free, finishes blob uploads before metadata transactions, and limits PostgreSQL locks to short row transitions. Both engines uphold identical `MetadataStore` invariants without serializing disjoint repositories or holding DB locks across blob I/O.

Lock modes follow the write pattern:

* `FOR NO KEY UPDATE` on target rows for operation-head appends, atomic publication, CAS reconciliation, repository registration, and blob record or replica updates. Unlike `FOR UPDATE`, child inserts can take `FOR KEY SHARE` foreign-key locks on the repository row concurrently.
* `FOR KEY SHARE` on the repository row for operation inserts, view inserts, and workspace project-binding checks. Commit writes insert lock-free with `commit_xid` (`pg_current_xact_id()`).
* `FOR UPDATE` only for workspace CAS, serializing concurrent tree writes on the `trees` row inside one transaction (so racing writers skip duplicate `UNNEST` batches once `ready = TRUE`), and repository deletion (with a namespace transaction advisory lock). Auto-migration and namespace registration take sorted transaction advisory locks.
* Read-only `REPEATABLE READ` transactions for multi-statement consistent reads, such as watermarked incremental commit sync (`pg_snapshot_xmin` plus commit-page queries).

On SQLSTATE `40001` (serialization failure) or `40P01` (deadlock), the server makes up to five attempts with exponential backoff and jitter. Each conflict drops the transaction, returns the pooled connection before sleeping, and increments the retry counter.

Across all backends, head reads and write-validation existence checks stay strong. Bounded-stale or read-replica reads are allowed only for immutable objects (with strong-read fallback on not-found) and listings not needing real-time freshness. Change IDs resolve within one repository, not through a Project-wide index, and landed changes use commit ID or review ID. Cross-repository change-ID semantics remain an open question.

### Whole-File Blobs and Range Reads

On ordinary source trees, content-defined chunking (CDC) and Merkle manifests add hashing cost, manifest indirection, extra roundtrips, and GC complexity that outweigh small-file deduplication. Buffering whole blobs in server RAM also risks memory exhaustion on large uploads.

In Milestone 1, blobs stay whole-file content-addressed objects under two-level hex-sharded keys with immutable `Cache-Control` headers and write-once conditional creates. Cloud Storage uses `ifGenerationMatch=0` (HTTP `412` is idempotent completion). S3 uses `If-None-Match: *`, handles HTTP `412` and concurrent `409` conflicts by verifying object visibility, and disables HTTP redirects so signed headers never leak. Inline storage (`INLINE_BLOB_THRESHOLD_BYTES`, default `0`) keeps non-empty blobs in object storage unless opted in.

Persistent `BlobStore` drivers expose native byte-range reads (in-memory slices without copying), avoiding whole-object RAM buffering. `ReplicatedBlobStore` adds an opt-in singleflight LRU cache (default 0 bytes, 60-second leader timeout) for objects up to 1 MiB and forwards larger range reads directly. Streaming uploads frame payloads in 64 KiB chunks, buffer up to 4 MiB per stream in RAM under a 256 MiB global budget (`--stream-memory-budget-mb`), and spill larger uploads (or uploads without a permit) to temp files under a 1 GiB upload spill budget up to a 512 MiB per-stream upload cap (`--max-file-mb` lowers it for files clients send) before write-before-publish persistence (`ReplicatedBlobStore` async write fan-out uses a separate 1 GiB spill budget in `--spill-dir` and checks the Git SHA-1 while copying, so peak `--spill-dir` use can reach 2x `--stream-spill-budget-mb`).

CDC stays gated behind telemetry showing multi-gigabyte mutable binaries (media or model checkpoints) saturating uplinks, or sparse reads that native byte-range reads cannot serve.

### Container and Workstation Transports

Containers cannot mount FUSE without extra privileges, while workstations on multi-gigabyte monorepos cannot copy full trees into memory at startup. Both share one jj CLI linked with `jj-lib` over one jj-server gRPC contract (see [Process Boundaries](process-boundaries.md)) and pick working-copy transport per host. On `main`, workspace crates pin one upstream `jj-lib` and `jj-cli` release without forks (proposing hooks upstream), and server-linked code passes per-request config directly without reading `$HOME`, user env vars, or writing to stdout/stderr.

<!--
Diagram styling and update instructions:
- Compact narrow Mermaid flowchart TD with rounded nodes, curvy basis arrows, storage cylinders, rounded subgraphs, and Light/Dark-adaptive translucent fills (no theme override): subtle blue (#4C7BD90F / #4C7BD9) for CLI clients, dashed subtle blue for planned jj-vfs, soft violet (#8E6CC424 / #8E6CC4) for optional jj-server-daemon cache, solid indigo (#4051B5 / #6C7EE1) for the server edge, medium blue (#4C7BD924 / #4C7BD9) for CompositeStore and MetadataStore cylinder, sky-blue cylinder (#2F9FDF24 / #2F9FDF) for BlobStore, airy tinted blue subgraph panels (#4C7BD908 / #4C7BD955), and #4C7BD9 arrows.
- To update: edit node or edge declarations below, keep labels wrapped with <br/> so width stays narrow, and preview in Markdown.
-->
```mermaid
%%{init: {"themeVariables": {"fontSize": "12px"}, "flowchart": {"curve": "basis", "nodeSpacing": 28, "rankSpacing": 46, "padding": 16, "subGraphTitleMargin": {"top": 8, "bottom": 14}}}}%%
flowchart TD
    classDef client fill:#4C7BD90F,stroke:#4C7BD9,stroke-width:1.5px,rx:10,ry:10;
    classDef companion fill:#4C7BD90A,stroke:#4C7BD9,stroke-width:1.5px,stroke-dasharray:5 4,rx:10,ry:10;
    classDef cache fill:#8E6CC424,stroke:#8E6CC4,stroke-width:1.5px,rx:10,ry:10;
    classDef server fill:#4051B5,stroke:#6C7EE1,stroke-width:1.5px,color:#FFFFFF,rx:10,ry:10;
    classDef core fill:#4C7BD924,stroke:#4C7BD9,stroke-width:1.5px,rx:10,ry:10;
    classDef metaStore fill:#4C7BD924,stroke:#4C7BD9,stroke-width:1.5px;
    classDef blobStore fill:#2F9FDF24,stroke:#2F9FDF,stroke-width:1.5px;

    subgraph Containers["Ephemeral Sandboxed Containers"]
        AgentCli("jj CLI (jj-lib)<br/>Mountless Local Checkout"):::client
    end

    subgraph Workstations["Developer Workstations"]
        DevCli("jj CLI (jj-lib)"):::client
        Vfs("jj-vfs / jjfsd<br/>Planned Low-Level Linux FUSE"):::companion
        Daemon("Optional jj-server-daemon<br/>UDS Proxy; M1 L1/L2 Cache"):::cache
        DevCli -->|"Local gRPC (UDS)"| Daemon
        Vfs -->|"Local gRPC /<br/>Planned Shared L2 Cache"| Daemon
    end

    subgraph Server["Multi-Backend jj-server<br/>(Milestone 1 Target)"]
        Edge("Fail-Closed Auth + gRPC Services<br/>+ M1 /healthz, /statz, /perfz, /metrics"):::server
        Comp("M1 CompositeStore<br/>Write-Before-Publish + Spill Budgets"):::core
        Edge --> Comp
    end

    subgraph Backends["Compiled-In Storage Backends<br/>(Milestone 1 Target)"]
        Meta[("MetadataStore<br/>Spanner (GoogleSQL)<br/>PostgreSQL 17 / SQLite (WAL)<br/>Memory")]:::metaStore
        Blob[("BlobStore + ReplicatedBlobStore<br/>Cloud Storage / SigV4 S3<br/>LocalFS / Memory")]:::blobStore
    end

    AgentCli -->|"Direct HTTP/2 gRPC"| Edge
    Daemon -->|"Pooled HTTP/2 gRPC"| Edge
    Comp --> Meta
    Comp --> Blob

    style Containers fill:#4C7BD908,stroke:#4C7BD955,stroke-width:1.5px,rx:12,ry:12
    style Workstations fill:#4C7BD908,stroke:#4C7BD955,stroke-width:1.5px,rx:12,ry:12
    style Server fill:#4C7BD908,stroke:#4C7BD955,stroke-width:1.5px,rx:12,ry:12
    style Backends fill:#4C7BD908,stroke:#4C7BD955,stroke-width:1.5px,rx:12,ry:12

    linkStyle default stroke:#4C7BD9,stroke-width:1.5px
```

On `main`, sandboxed containers call jj directly against jj-server over gRPC to hydrate a local working copy with no daemon or FUSE mount. That avoids `CAP_SYS_ADMIN`, `PR_SET_NO_NEW_PRIVS` `EPERM` on fusermount3, memory-snapshot volume conflicts, and egress blocks. It also avoids recursive inotify watchers (which hit `fs.inotify.max_user_instances` = 128 per UID and fall back to rescans) and custom non-`jj-lib` CLI parsers that drift from upstream flags and revsets.

Mountless tmpfs seeding does not replace a virtual filesystem on workstations or multi-gigabyte monorepos, where full tree copies consume hundreds of MiB of RAM and add linear startup latency. Workstation FUSE in jj-vfs is a planned, unproven companion transport paired with optional jj-server-daemon caching under one eviction owner and mode `0700` L2 disk permissions. It uses the low-level Linux FUSE inode API for `Readdirplus`, monotonic synthetic mtimes for kernel directory auto-invalidation across historical checkouts, and flag-gated kernel passthrough. Local writes flush via detached background workers with deadlines so backend throttling never stalls callers in uninterruptible Linux D-state (unkillable even with `kill -9`), returning `ENOSPC` or `EDQUOT` when local capacity fills.

### Operational Limits and Service Boundaries

Past 1,000 concurrent agents, deployments face ID hotspots, cross-repo indexing fan-out, quota retry storms, and silent history loss if cleanup runs blindly.

**IDs and cross-repo indexing.** Repository and workspace keys use opaque, collision-resistant IDs (UUIDv4 or 64- to 128-bit random keys, see [Hierarchy](hierarchy.md)) to avoid sequential counter hotspots and 32-bit exhaustion. In Milestone 1, swarm containers set `jj-server.sync-project-commits = false` (`JJ_SERVER_SYNC_PROJECT_COMMITS=0`) so *N* isolated repositories avoid *O*(*N*<sup>2</sup>) indexing fan-out while preserving revsets for reachable commits.

**Quotas (planned).** Quota checks run before row or storage allocation instead of relying on rollback (see [Hierarchy](hierarchy.md)). Short-TTL negative caches, invalidated on deletion, block over-limit scans. Keep quota negative caches separate from authorization, and never cache permission-denied results in an object or quota cache. Per-user write quotas (files, trees, commits, views, operations) use dual-window (burst and sustained) budgets sized for jj's auto-snapshotting rate, count serialized bytes or directory entries alongside object counts, and leave the working copy readable and recoverable on mid-operation rejection.

**Retries and error mapping.** Assign each retryable failure class to one retry owner: storage serialization in jj-server, expected-heads CAS in reconciliation, and local socket drops in the CLI. Keep inner SDK and transport retries off beneath outer loops, and have any retrying daemon mark already-retried errors (planned for Milestone 2+) so the CLI does not re-retry them. In Milestone 1, retryable failures (`UNAVAILABLE` transport errors, expected-heads `ABORTED` races) stay separate from non-retryable rejections (`FAILED_PRECONDITION` hard quota ceilings, per-caller `RESOURCE_EXHAUSTED`, requiring caller remediation). Proxies and wrappers must never translate `RESOURCE_EXHAUSTED` into `DEADLINE_EXCEEDED`, which generic RPC clients may retry. Caller-recoverable errors map to client status codes (`INVALID_ARGUMENT`, `NOT_FOUND`, `PERMISSION_DENIED`, `FAILED_PRECONDITION`, `ABORTED`, `CANCELLED`) rather than `INTERNAL` so they do not burn availability SLOs.

**Soft delete and garbage collection (planned).** Repository deletion starts as a soft delete with a bounded recovery hold after reference verification, then rate-capped, version-checked physical erasure (see [Hierarchy](hierarchy.md)). Plain row-deletion TTLs belong only on ephemeral auxiliary tables, never on `Operations` or core history tables, where blind expiry deletes live heads of idle repositories or breaks `jj undo`. Any future collector must reclaim core history by reachability, using a grace window longer than the maximum staged write or a reachability re-check inside the write transaction so lock-free write validation never races with deletion.

**Observability, auth, and service scope.** On `main`, auth fails closed on empty or partial configs, blocks unauthenticated non-loopback binds unless `--allow-unauthenticated` is passed, and restricts `worker-for-actor` credentials to read-only RPCs. The server instruments non-health gRPC calls with lock-free counters, Prometheus histograms, and *O*(1)-memory latency rings on `/healthz`, `/statz`, `/perfz`, and `/metrics` via `--metrics-listen` (which also serves authenticated `jj_server.v1.Admin` gRPC and fails closed on unauthenticated non-loopback binds unless `--allow-unauthenticated` is set). Production manifests exclude `--allow-unauthenticated`, placeholder tokens, `synchronous_commit=off`, and unsized `POSTGRES_MAX_CONNS` pools exceeding `max_connections`. Core crates stay scoped to VCS storage, wire contracts, caching, observability, and base manifests. Remote build execution, build-cache mirroring, provenance databases, workflow operators, and web consoles deploy outside core crates.

## Considered Options and Trade-Offs

| Decision Area | Chosen Approach | Rejected Alternatives | Trade-Off |
| :--- | :--- | :--- | :--- |
| **Backend compilation** | Compile all drivers into one binary | Cargo feature gates, plugins | Modest binary size increase for one image and zero untested feature builds |
| **Spanner connectivity** | Native GoogleSQL Spanner backend | PostgreSQL clients over PGAdapter | Two SQL drivers preserve interleaving, bounded batching, and native retries |
| **PostgreSQL 17 isolation** | `READ COMMITTED` + narrow row locks + `40001`/`40P01` retries | Blanket `SERIALIZABLE`, coarse parent `FOR UPDATE` | Narrow locks avoid cross-repo SSI aborts while matching Spanner |
| **Blob layout** | Whole-file blobs, range reads, 4/256 MiB RAM, 1 GiB spill, 512 MiB file cap, gated CDC | Milestone 1 Merkle chunking, unbounded RAM | Re-uploads modified large binaries until telemetry triggers CDC |
| **Working copy** | Mountless direct gRPC (`main`) + planned workstation FUSE | Universal tmpfs + inotify, privileged container FUSE | Dual transport keeps sandboxes unprivileged and monorepos scalable |
| **Service boundary** | Core VCS storage, caching, and observability only | Bundled build mirror, provenance DB, operators, UI | External pipeline wiring for a lean Apache-2.0 VCS core |

## Current Implementation vs. Planned Evolution

### On `main` Today (Milestone 1)

* Storage backends: All drivers compile into jj-server with no Cargo storage feature flags: Cloud Spanner, Spanner Omni, Spanner Emulator, PostgreSQL 17 (`deadpool-postgres`, `tokio-postgres`, `rustls`), WAL-mode SQLite (8-reader pool), in-memory, Cloud Storage, SigV4 S3 (redirects disabled), LocalFS, and `ReplicatedBlobStore`.
* Concurrency and batching: PostgreSQL `READ COMMITTED` narrow locks, `REPEATABLE READ` commit-sync reads, advisory locks, and 5-attempt `40001`/`40P01` retries. Spanner interleaving, serializable read-write `Ready = FALSE` tree staging above 4,000 entries or 8 MiB (unproven), and 5,000-row delete batches.
* Blobs, swarms, auth, and metrics: 64 KiB framing, 4/256 MiB RAM and 1 GiB upload spill budgets (plus a separate 1 GiB spill budget for async write fan-out in `--spill-dir`) with a 512 MiB per-stream cap, byte-range reads, mountless direct CLI gRPC, optional jj-server-daemon L1/L2 cache, `jj-server.sync-project-commits = false`, fail-closed Bearer/OIDC/TokenReview auth (including non-loopback `--metrics-listen` binds serving `jj_server.v1.Admin` gRPC), and `/healthz`, `/statz`, `/perfz`, `/metrics`.

### Planned Evolution

* Quotas and GC (unproven): pre-allocation quotas with auth-separated negative caching, dual-window auto-snapshot write quotas, and soft-delete plus reachability-based GC (see [Hierarchy](hierarchy.md)).
* Cross-backend CI: parameterized contract tests across all compiled backends and direct/daemon paths, plus multi-writer stress tests on live Cloud Spanner and PostgreSQL 17.
* Workstation transport and chunking (unproven): low-level Linux FUSE in jj-vfs, single-owner L2 cache sharing with jj-server-daemon (mode `0700`), and telemetry-gated CDC.

## Non-Negotiable Invariants

### DO

**On `main`:**

* Compile all storage drivers into jj-server with zero Cargo storage feature flags, call native Cloud Spanner GoogleSQL APIs directly without PGAdapter, and fail closed on non-loopback auth.
* Support mountless direct gRPC hydration for sandboxed containers (workstation FUSE in jj-vfs is a planned companion), and keep companion build, provenance, or console services outside core crates.
* Avoid sequential counters or owner usernames in new primary keys.
* Keep head reads and write-validation existence checks strong. Use bounded-stale or replica reads only for immutable objects (with strong-read fallback on not-found) and listings.
* Pin one upstream `jj-lib` and `jj-cli` release across workspace crates without forks, and keep server-linked code free of `$HOME`, user env vars, and stdout/stderr I/O.
* Run handler and CLI end-to-end tests against a real jj-server stack with per-test namespace isolation, testing SQL and engine changes against real engines rather than `MemoryMetadataStore`.
* Keep one retry owner per failure class and disable inner retries beneath outer loops.

**Milestone 1 (enforce as each PR lands):**

* Compile every `MetadataStore` and `BlobStore` driver into the binary, test all drivers against one trait contract, default omitted repository IDs to stateless wide IDs (UUIDv4) while keeping owner principals out of schema primary-key columns (aside from the temporary opt-in `--auth-enforce-actor-repo-suffix` naming guard), and require blob flags (`--blob-store`, `--gcs-bucket`, `--s3-bucket`, or `--blob-path`) for durable metadata stores.
* Keep Spanner mutations under the 80,000-cell ceiling with bounded tree-entry and 5,000-row delete batches.
* Run PostgreSQL 17 on `READ COMMITTED` with `FOR NO KEY UPDATE` and `FOR KEY SHARE` parent locks, targeted `FOR UPDATE` locks, `REPEATABLE READ` watermarked commit-sync reads, and connection-releasing `40001`/`40P01` retries.
* Keep blobs whole-file with write-once creates (`ifGenerationMatch=0`, `If-None-Match: *` with `412`/`409` handling), disabled S3 redirects, byte-range reads, 4/256 MiB RAM and 1 GiB spill budgets, and a 512 MiB per-stream upload cap.
* Set `jj-server.sync-project-commits = false` for swarms, and serve `/healthz`, `/statz`, `/perfz`, and `/metrics` (with authenticated `jj_server.v1.Admin` gRPC on `--metrics-listen`).
* Separate retryable `UNAVAILABLE` and expected-heads `ABORTED` from non-retryable `FAILED_PRECONDITION` and `RESOURCE_EXHAUSTED`, and map caller-recoverable errors to client status codes rather than `INTERNAL`.

**Milestone 2+ (once daemon retries are added):**

* Mark already-retried upstream errors in jj-server-daemon so the CLI does not re-retry them.

### DO NOT

* Gate storage backends behind Cargo feature flags or route Cloud Spanner through PGAdapter or any wire-translation proxy.
* Enable blanket `SERIALIZABLE` on PostgreSQL 17 without eliminating cross-repo SIReadLock aborts, upgrade parent locks to `FOR UPDATE` on non-delete writes, hold DB locks across `BlobStore` I/O, or add a Project-wide change-ID index.
* Place plain row-deletion TTLs on `Operations` or core history tables, cache permission-denied results in an object or quota negative cache, retry `RESOURCE_EXHAUSTED`, or translate `RESOURCE_EXHAUSTED` into `DEADLINE_EXCEEDED`.
* Re-enable automatic HTTP redirects on S3 blob clients, or add content-defined chunking before telemetry shows multi-gigabyte mutable assets saturating uplinks.
* Replace planned workstation FUSE with universal tmpfs seeding, recursive inotify, custom non-`jj-lib` CLI parsers, or privileged container FUSE, or block planned FUSE write handlers on remote retries.
* Ship `--allow-unauthenticated` on non-loopback production binds, placeholder bearer tokens, `synchronous_commit=off`, unsized PostgreSQL pools exceeding `max_connections`, or bundled build, provenance, or console services inside core crates.
