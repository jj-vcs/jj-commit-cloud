# Typed Relational Metadata and Blob Storage Separation

## Summary

An opaque `(scope, kind, digest) -> bytes` table cannot support server-side indexing, wide directories, or ranged file streaming. Starting in Milestone 1, `CompositeStore` splits persistence across two async traits: typed relational tables behind `MetadataStore` for graph and coordination state, and object storage behind `BlobStore` for file bytes.

* Key shared graph tables by project ID and `Repositories` by an opaque UUID. Keep `Operations` top-level, and interleave only bounded co-read pairs (`TreeEntries`, `Workspaces`, and planned per-commit modified paths).
* Write wide directories in bounded batches under Spanner's 80,000-mutation and 100 MiB limits. Further wide-directory scaling follows three planned stages: telemetry, one-hop pending-tree deltas, and chunked trees behind a Git boundary.
* Publish objects bottom-up using lock-free read-only checks before short write transactions. Normal head updates stay additive; exact-head CAS is reserved for reconciliation and workspace updates ([Oplog Reconciliation](oplog-reconciliation.md)).
* Store file payloads in Cloud Storage, S3-compatible stores, or local disk. The server verifies digests, checks `ProjectBlobs` ownership, runs authorization ahead of any stateless cache hit, and falls back to the origin bucket on replication lag.
* Milestone 2+ covers project-scoped `Views`, reachability GC, chunked distributed caches, signed resumable uploads, and physical-pointer obliteration.

## Context and Constraints

An opaque `(scope, kind, digest) -> bytes` table works while a commit graph fits in RAM, but breaks on monorepos with tens or hundreds of millions of commits, virtual filesystems (jj-vfs), and agent fleets generating millions of snapshots daily.

Graph metadata and file payloads have opposite needs. Commits, trees, views, and operation heads are compact records needing secondary indexes, range scans, and atomic multi-row transactions. File payloads span kilobytes to gigabytes, stay immutable once hashed, and suit ranged streaming and HTTP edge caches.

Physical limits also shape the schema:

* **Row and transaction caps:** Cloud Spanner caps columns at 10 MiB and single transactions at 80,000 mutations (written columns plus index entries) and 100 MiB of mutations.
* **Split and hotspot limits:** Co-locating unbounded history under one parent row breaches Spanner's 4 GiB split guideline and triggers write pushback. Monotonic counters and unsharded timestamp indexes serialize bursts onto hot splits.
* **Cross-region and write-tail asymmetry:** Multi-region quorums add WAN latency to strong reads and writes, async bucket copies lag metadata commits, and synchronous multi-step cloud object writes add high tail latency compared with cached reads.

## Decision

### Relational Metadata and Indexing

Prefix lookups, ancestry walks, path history, and VFS attribute queries need server-side indexes. Shared graph tables key by `ProjectId` from day one. `Repositories` keys by an opaque UUIDv4 `RepoId` with a required `ProjectId` column and project index, never by username or sequential counter ([Data Model](../data-model.md), [Hierarchy](hierarchy.md)). Omitting owner identity avoids key rewrites on ownership transfer, though the server must read the repository row before checking access. Every RPC taking both a repository ID and a workspace ID must verify the workspace belongs to that repository.

Keep three identities separate: a commit ID names an immutable snapshot, a change ID tracks a draft across rewrites in one repository, and a landed change uses its commit ID or review ID. Resolve change IDs per repository instead of a project-wide change-ID index, which amplifies writes on draft rewrites and mixes unrelated rewrites across repositories. Cross-repository and post-landing change-ID rules remain open.

Ancestry queries use a topological generation number (one plus max parent generation) on every commit. Planned Milestone 2+ additions pair that with bounded ancestry lists (~100 recent ancestors) on commits and operations, avoiding batch-refreshed graph databases and racy mutable graph-union tables. Planned interleaved modified-path and modified-subtree tables under `Commits` index path history without hitting the 10 MiB cap. Tree-level conflicts on commits eliminate separate path-conflict tables. Blob sizes in `Blobs` populate inline file lengths on tree reads without changing Git hashes or forcing per-file `ls -l` stats.

The schema omits flattened repository pointers duplicating active heads, views, and visible commits. Write-ordering bugs can leave them stale, and parallel prefetching gives similar latency without the risk.

Four rules govern schema evolution:

* Hide raw row structs behind `MetadataStore`.
* Roll out DDL before binaries, leaving new columns on content-addressed tables empty until canonical hashes cover them.
* Store blob locations in plain string or binary columns across Cloud Spanner, PostgreSQL 17, and SQLite, never in proprietary external-blob extensions.
* Keep adjacent services such as code review in separate typed tables referencing immutable commit IDs, never in an untyped VCS tag bag.

### Spanner Table Topology

Co-locating unbounded history under one parent key breaches Spanner's 4 GiB split guideline and triggers write pushback. Core tables stay top-level so Cloud Spanner splits large projects and busy repositories independently. Shared graph tables (`Commits`, `Trees`, `Symlinks`, `ProjectBlobs`) key by `ProjectId` first, `Blobs` keys globally by digest, `Projects` keys by a caller-chosen or generated `ProjectId` (free of usernames and sequential counters), and `Repositories` keys by a wide opaque ID (`Repositories` also carries a `ProjectId` column and index). `Views` stays top-level and repo-scoped (`RepoId, ViewId`) in Milestone 1. Milestone 2+ plans to move it to project scope (`ProjectId, ViewId`) for cross-repository deduplication and metadata-only cloning.

`Operations` must stay top-level. Never interleave it under `Repositories`, even with non-parent interleaving, which drops parent checks while still packing rows under one root key. Under agent bursts, co-located operations fill one split and trigger throttling.

Never apply `ROW DELETION POLICY` TTLs to `Operations` or other core history tables. A blind TTL can delete an idle repository's active head or wipe an object just verified by a lock-free Phase 1 read. Reserve row-deletion TTLs for ephemeral tables (notifications, queues, staged upload prefixes). In planned lifecycle evolution (Milestone 1 hard-deletes repositories synchronously in bounded batches), start repository deletion as a soft delete and gate core-table GC on reachability checks with a grace window or write-transaction re-check.

Interleave only bounded co-read pairs: `TreeEntries` in `Trees`, `Workspaces` in `Repositories`, and planned modified-path rows in `Commits`. For bottom-up tables (`TreeEntries`, modified paths), non-parent interleaving (`INTERLEAVE IN`) lets writers commit child batches before the parent row so partial objects stay invisible, trading orphan rows on crash and no cascade delete. Where a schema uses `INTERLEAVE IN PARENT ... ON DELETE CASCADE`, as Milestone 1 Spanner does for `TreeEntries` and `Workspaces`, the parent row must exist first and multi-transaction writes need a `Ready` visibility flag.

### Wide Directories

Directories with tens or hundreds of thousands of entries overflow Spanner's 10 MiB column cap in one cell and block pagination. Splitting each directory into a `Trees` header row and interleaved `TreeEntries` rows keyed by `(ProjectId, TreeId, Name)` removes the cap, lets the server apply sorted deltas in one pass, and lets it deprioritize hot wide-directory reads.

Wide directories also exceed Spanner's 80,000-mutation and 100 MiB transaction limits. The proven way to hide partial trees is children-first writing: commit bounded entry batches first, then insert the parent `Trees` row last using non-parent interleaving. Where the schema requires the parent row first, Milestone 1 Spanner stages `Trees.Ready` (not yet proven under load): it uses an insert-only `Trees(Ready = FALSE)` mutation (ignoring `AlreadyExists` so `Ready` transitions monotonically `FALSE -> TRUE` and never hides an already-ready tree), streams 4,000-entry or 8 MiB batches, and flips `Ready` true on the last batch. Milestone 1 PostgreSQL commits 1,000-entry `UNNEST` batches inside one `READ COMMITTED` transaction, taking `FOR UPDATE` on the `trees` row to serialize concurrent writers for the same `tree_id` and skip duplicate inserts once `ready = TRUE`. SQLite commits whole trees in one `IMMEDIATE` transaction. Any client or daemon packing multiple objects into one write request must check a conservative batch byte cap well below 100 MiB before adding to a non-empty batch, while letting an empty batch carry one oversized object for server-side staging.

Canonical Git tree hashing rehashes all *N* entries after any single-file edit. Wide-directory scaling follows three planned stages (none implemented yet):

1. **Stage 1 (Observability):** Measure directory-size classes, write amplification, and byte quotas before changing object formats.
2. **Stage 2 (Pending-tree deltas):** Keep canonical Git hashes in `BYTES(64)` columns so longer hashes fit later. Store one-hop pending-tree deltas pointing to a materialized full manifest, protect live bases from GC via base-reference tracking, and cache hot base manifests in RAM for fast hashing. Delta RPCs validate only changed entries against a verified base. Commit full entries before exposing a tree, and always read as a delta when a delta base is set so concurrent dual-representation writes stay deterministic.
3. **Stage 3 (Chunked trees):** Add bounded-chunk Prolly or prefix trees behind a Git translation boundary only if Stage 1 telemetry shows *O*(log *N*) writes and bounded cold reads are needed ([Portability and Scale](portability-and-scale.md)).

### Bottom-Up Publishing

To prevent dangling references without mutable verification flags or lock contention on shared objects, writers publish bottom-up in two phases:

<!--
Diagram styling and update instructions:
- Compact Mermaid flowchart TD with rounded nodes, curvy basis arrows, and Light/Dark-adaptive translucent fills (no theme override): subtle blue (#4C7BD90F / #4C7BD9) for the writer, soft violet (#8E6CC424 / #8E6CC4) for Phase 1 verification, solid indigo (#4051B5 / #6C7EE1) for the atomic Phase 2 commit transaction, medium blue (#4C7BD924 / #4C7BD9) for project graph tables, warm amber (#E07A3824 / #D9732B) for repository tables, sky blue (#2F9FDF24 / #2F9FDF) for BlobStore upload and global Blobs metadata, and #4C7BD9 arrows.
- Update labels/edges when write ordering, Views scoping, or interleaving changes; keep at most two peer nodes per rank.
-->
```mermaid
%%{init: {"themeVariables": {"fontSize": "12px"}, "flowchart": {"curve": "basis", "nodeSpacing": 18, "rankSpacing": 32, "padding": 8}}}%%
flowchart TD
    classDef client fill:#4C7BD90F,stroke:#4C7BD9,stroke-width:1.5px,rx:10,ry:10;
    classDef step fill:#8E6CC424,stroke:#8E6CC4,stroke-width:1.5px,rx:10,ry:10;
    classDef commitTx fill:#4051B5,stroke:#6C7EE1,stroke-width:1.5px,color:#FFFFFF,rx:10,ry:10;
    classDef projGraph fill:#4C7BD924,stroke:#4C7BD9,stroke-width:1.5px,rx:10,ry:10;
    classDef oplog fill:#E07A3824,stroke:#D9732B,stroke-width:1.5px,rx:10,ry:10;
    classDef blobStep fill:#2F9FDF24,stroke:#2F9FDF,stroke-width:1.5px,rx:10,ry:10;

    Writer("Writer (CLI / Agent)<br/>Bottom-Up Publish"):::client
    BlobPut("1. BlobStore Upload<br/>Cloud Storage / S3 / Disk<br/>Write-Once, Server Digest"):::blobStep
    Phase1("2. Phase 1: Lock-Free Read-Only<br/>Verify Direct Deps & Blobs"):::step
    Phase2("3. Phase 2: Short Write Txn<br/>Insert Rows & Additive OpHeads"):::commitTx

    GraphTop("Top-Level Project Graph<br/>Commits, Trees, Symlinks,<br/>ProjectBlobs"):::projGraph
    RepoTop("Repositories (Top-Level)<br/>Opaque RepoId & OpHeads"):::oplog

    TreeEnt("TreeEntries (Interleaved)<br/>(ProjectId, TreeId, Name)"):::projGraph
    Ws("Workspaces (Interleaved)<br/>Attached Checkouts"):::oplog

    BlobsMeta("Blobs (Top-Level)<br/>Size & Locations"):::blobStep
    OpsViews("Operations & Views (Top-Level)<br/>Reachability GC &<br/>Project Views Planned"):::oplog

    Writer --> BlobPut --> Phase1 --> Phase2
    Phase2 --> GraphTop
    Phase2 --> RepoTop
    GraphTop -->|"INTERLEAVE"| TreeEnt
    RepoTop -->|"INTERLEAVE"| Ws
    GraphTop -.->|"BlobId"| BlobsMeta
    RepoTop -.->|"RepoId"| OpsViews

    linkStyle default stroke:#4C7BD9,stroke-width:1.5px
```

Writers publish blobs and symlinks first, then trees, commits, views, operations, and repository heads. Phase 1 checks direct dependencies, including `ProjectBlobs` ownership, in a lock-free read-only lookup (`single_use()` on Spanner). Phase 2 inserts immutable rows in short write transactions (`write_only_transaction()` on Spanner) and updates mutable state in short atomic per-repository transactions (`Serializable` on Spanner, and `READ COMMITTED` with narrow parent-row locks on PostgreSQL per [Portability and Scale](portability-and-scale.md)). Across backends, propagate RPC cancellation into parallel Phase 1 reads to stop zombie queries, and write ancestry walks iteratively instead of recursively. Once per-commit path indexing lands, the server recomputes or verifies modified-path and modified-subtree lists itself.

Normal head updates (`UpdateOpHeads`, `PublishOperation`) are additive inside that transaction: the server removes supplied parent heads, keeps sibling heads, and adds the new operation ID without failing on concurrent writers. Retries before supersession are safe because every semantic field sits in the operation hash and the head-set update is atomic. To prevent late replays from resurrecting a superseded operation, every Milestone 1 backend sets a publication marker (`Operations.Published` on Spanner, `NOT NULL` `operations.published` on PostgreSQL and SQLite, and an in-memory flag on `MemoryMetadataStore`) inside the publish transaction and skips re-adding already-published heads. Exact-head CAS (`ABORTED` on mismatch) applies only to reconciliation and expected-operation workspace updates ([Oplog Reconciliation](oplog-reconciliation.md)). Because Phase 1 and Phase 2 span separate transactions, planned GC enforces a grace window longer than max staged uploads or re-checks reachability inside the write transaction.

Milestone 1 handles four write-path edge cases. Tree validators accept duplicate subtree hashes at distinct paths in one request, and already-ready trees return early without rewriting entries. Unchanged blobs verify `ProjectBlobs` membership in lock-free batched reads. Duplicate `BlobStore` uploads exit early via write-once preconditions without leaking cross-project existence ([Access Control](access-control.md)). Planned Milestone 2+ server actions validate against an in-memory staging cache before committing, and write quotas cap object counts, bytes, and entries after advisory burn-in ([Portability and Scale](portability-and-scale.md)).

### Spanner Operational Hygiene

Agent fleets generate write bursts that expose Spanner hotspots and replica lag. Key rows with UUIDv4 or hash-prefixed wide IDs and prepend hash-shard prefixes to timestamp indexes. Keep hot global rows, mutable counters, and keep-alives out of per-workspace writes, and bound every transaction by time, rows, and bytes. Run path-scoped reads, pagination, and tombstone pruning under one pinned snapshot timestamp.

Default to strong reads for repository heads, workspace pointers, and write-validation checks so lagging replicas cannot cause missing-object errors or phantom forks. Multi-region clusters may opt into bounded-staleness or local read-only replica reads for listings not needing live freshness, and for immutable objects (commits, trees, blob locations) only with strong-read fallback on miss. Run sweeps, GC, and backfills via low-priority traffic, read-only replicas, or batch compute, defining retention upfront and weighing dedicated instances against shared burst headroom.

Top-level graph tables omit foreign keys so backing indexes do not take write locks. Planned out-of-band audits verify tree-to-blob, tree-to-subtree, commit-to-tree and parent, view-to-commit, operation-to-view, and repository-to-operation links over one snapshot whose version-retention window exceeds scan duration. Never run unthrottled full-table scans against serving database instances.

### Commodity Blob Storage

Inline relational blobs hit 4 MiB transport and 10 MiB column limits, raise database spend, and block HTTP caching. Storing unsubmitted blobs in workspace or VFS overlays ties durability to GC races and keyframe compaction caps. `BlobStore` streams bytes to Cloud Storage, S3-compatible stores, or local disk behind a mockable trait with byte-range reads, write-once creates (`if_generation_match = 0` on Cloud Storage, `If-None-Match: *` on S3), and separate production and load-test buckets.

Multi-step cloud writes (create, stream, finalize, verify) add tail latency that governs interactive and agent write SLOs. Any small-blob optimization, whether async write buffering or opt-in inlining via `INLINE_BLOB_THRESHOLD_BYTES` (default `0`), must target synchronous write latency while weighing Spanner cost, dual paths, and obliteration scope.

Per-request caches are the proven baseline on a multi-tenant server. Shared cross-request read caches carry isolation and invalidation risks and are not yet proven under load. Milestone 1 replicated blob routing includes an opt-in LRU cache (default `0` bytes) for whole blobs up to 1 MiB and forwards larger ranges. Any shared read cache must verify authorization and ownership on every hit, never serve one principal's or tenant's objects to another, and never cache permission-denied responses in an object cache (keep quota negative caches separate). Cache only stateless bytes or immutable handle metadata, and build an ephemeral SDK reader per fetch so handles never leak buffers or telemetry.

Ingestion recomputes digests incrementally server-side without trusting client hashes or re-reading finalized objects into RAM. Milestone 1 `WriteFileStream` hashes in one pass when `total_size` is set, enforcing a 512 MiB per-stream upload cap (`--max-file-mb` lowers it for files clients send) with a 4 MiB per-stream RAM buffer, a 256 MiB global RAM budget (`--stream-memory-budget-mb`), and a 1 GiB upload disk spill budget (`ReplicatedBlobStore` async write fan-out uses a separate 1 GiB spill budget in `--spill-dir` and verifies the Git SHA-1 while staging, so peak `--spill-dir` usage can reach 2x `--stream-spill-budget-mb`).

Physical bytes deduplicate globally by digest while `ProjectBlobs` tracks project ownership. Because Spanner commits outpace async bucket copies, `Blobs` records `PrimaryLocation` and `ReplicatedLocations`. Milestone 1 routing tries the local bucket first, falls back to the origin bucket on 404, and schedules read-repair ([Cloud Spanner and Cloud Storage Architecture](../spanner-and-gcs-design.md)). Planned routing checks `ReplicatedLocations` first to skip wasted local 404s while keeping 404 fallback for drift.

Three Milestone 2+ features are unvalidated design targets:

* **Chunked distributed caches:** Split large files into 1 MiB schema-versioned entries and fail open on outage.
* **Resumable uploads:** Bind sessions to signed principal-scoped tokens, propagate dual-write errors, and stage under a lifecycle-TTL prefix before promotion.
* **Physical pointer indirection:** Separate a mutable physical pointer on `Blobs` from the immutable logical digest so global obliteration redirects to a tombstone without rewriting Merkle trees, using physical-ID cache keys, bounded TTLs, and per-project or per-path overrides for selective obliteration.

### Project and Path Access Boundaries

`ProjectBlobs` ownership and source-read verification on uploads and copies isolate single-trust projects over deduplicated bytes. Tree RPCs carry a `path` field today. Preserving `path` on tree RPCs and adding optional `path` fields on file and symlink RPCs in Milestone 1 keeps path-scoped read restrictions and unproven future Merkle-opaque trees additive, with authorization, ownership, and audit checks ahead of every cache ([Access Control](access-control.md)).

### Write and Cross-Region Read Walkthrough

1. An agent in us-central1 edits a file in a 10,000-entry directory and streams it to `WriteFileStream`.
2. The server verifies Git SHA-1, writes the blob to the us-central1 bucket (`if_generation_match = 0`), and records `Blobs` (`PrimaryLocation` us-central1) and `ProjectBlobs` in Spanner.
3. On `WriteTree`, Phase 1 verifies child blobs and subtrees in a lock-free `single_use()` read. Phase 2 stages `Trees` (`Ready = false`) with an insert-only mutation (ignoring `AlreadyExists` so `Ready` never regresses from `true`), streams three batches of up to 4,000 `TreeEntries` in serializable read-write transactions (`run_rw_tx`), and flips `Ready` true on the last batch.
4. `WriteCommit`, `WriteView`, `WriteOperation`, and `UpdateOpHeads` publish bottom-up. `UpdateOpHeads` atomically removes supplied parent heads, keeps sibling heads, and adds the new head.
5. Before async replication reaches europe-west1, a reader there loads the commit and tree from Spanner, verifies `ProjectBlobs` ownership, and fetches the file via replicated blob routing.
6. On a local 404 (or planned `ReplicatedLocations` pre-check), europe-west1 streams from us-central1, coalescing concurrent misses via singleflight, serves the caller, and schedules read-repair.

## Considered Options and Trade-Offs

| Option | Queries and Indexes | Wide Trees and VFS | Concurrency and Scale | Operational Trade-Offs |
| :--- | :--- | :--- | :--- | :--- |
| **Opaque KV `(scope, kind, digest) -> bytes`** | No ancestry, path, or commit indexes | 10 MiB cell caps; `ls -l` stats every blob | No staged batches or pagination | Small trait; fails monorepos and agent fleets |
| **Relational + All Blobs Inline** | Full relational indexes | Inline sizes; interleaved `TreeEntries` | Hits 10 MiB column and 4 MiB RPC caps | High DB spend; blocks HTTP caching |
| **Relational + Workspace Overlays** | Full relational indexes | Draft blobs couple to VFS overlay logs | Keyframe caps and GC races wedge checkouts | Manual log rotation; breaks Merkle sharing |
| **Typed `MetadataStore` + Commodity `BlobStore` (Chosen)** | Generation, commit, repo-scoped change-ID lookups | Interleaved `TreeEntries`, bounded batches, inline sizes | Lock-free Phase 1, top-level Ops, ranged blobs | Requires bottom-up ordering and lag fallback |

Three rejected sub-patterns are also settled:

* **Interleaving `Operations` under `Repositories`:** Even non-parent interleaving keeps physical co-location under one root key and triggers split pushback under agent bursts.
* **Alternative wide-directory formats:** Inline packed subtrees lose density on the first edit and complicate rollouts. Plain bitwise XOR hashing is broken by linear collision attacks, and repo-level Prolly trees break per-directory abstractions and make renames *O*(*N*). Multiset hashes (`LtHash`, `ECMH`) remain an open evaluation alongside directory-level chunking, trading full-manifest cold reads against delete point-reads.
* **Proprietary external-blob DB extensions:** Engine-specific extensions break portability across Spanner, PostgreSQL 17, and SQLite and complicate backups and tests.

## Current Implementation vs. Planned Evolution

On `main` today (Milestone 1):

* **Split drivers:** `CompositeStore` coordinating `MetadataStore` (Spanner, PostgreSQL 17, SQLite, in-memory) and `BlobStore` (Cloud Storage, S3, local disk, in-memory with replicated blob routing).
* **Schema:** Top-level `Projects`, `Repositories` (`RepoId` PK with `ProjectId` column and index), `Operations` (`Published` on Spanner, `NOT NULL` `published` on PostgreSQL and SQLite), repo-scoped `Views`, `Commits` (`Generation`, hash-sharded `CommitsByInsertedAt` on Spanner, `commit_xid` on PostgreSQL, `seq` on SQLite, no project-wide change-ID index), `Trees`, `Symlinks`, `ProjectBlobs`, and `Blobs` (`INLINE_BLOB_THRESHOLD_BYTES` default `0`, `PrimaryLocation`, `ReplicatedLocations`), plus interleaved `TreeEntries` and `Workspaces`.
* **Wide-tree staging:** Insert-only `Trees(Ready = FALSE)` staging (monotonic `FALSE -> TRUE`) in 4,000-entry or 8 MiB Spanner batches, 1,000-entry PostgreSQL `UNNEST` batches in one transaction serialized by `FOR UPDATE` on `trees`, or one SQLite `IMMEDIATE` transaction.
* **Validation, hashing, and routing:** Bottom-up publishing runs `single_use()` Phase 1 checks, `write_only_transaction()` inserts (and `run_rw_tx` serializable transactions for staged wide-tree batches), additive `OpHeads` updates, and exact-head CAS in reconciliation. Writes compute server-side Git SHA-1 in `BYTES(64)` with `WriteFileStream` single-pass hashing (4 MiB RAM buffer, 256 MiB RAM budget, 1 GiB upload spill budget plus a separate 1 GiB spill budget for async write fan-out in `--spill-dir`, 512 MiB per-stream cap), populate inline tree sizes, and accept optional `path` on file and symlink RPCs. Cross-region reads try the local bucket first with 404 fallback, singleflight coalescing (60-second leader timeout), and an opt-in LRU cache (`0` default, up to 1 MiB).

Planned evolution (Milestone 2+):

* **Schema and Spanner scale:** Project-scoped `Views`, reachability GC with soft-delete repos, out-of-band snapshot-pinned integrity audits, bounded ancestry lists, interleaved modified-path tables, and opt-in bounded-staleness or replica reads for immutable objects with strong-read fallback.
* **Blob routing, caching, and obliteration (unvalidated targets):** `ReplicatedLocations` pre-checks ahead of local 404 fallback, 1 MiB schema-versioned chunked distributed caches (failing open, keyed by physical blob ID once indirection lands), physical pointer indirection with selective tombstones, and signed resumable uploads with lifecycle-TTL prefixes.
* **Wide directories, server actions, and access:** Stage 1 telemetry and byte quotas calibrated by advisory burn-in, Stage 2 one-hop pending-tree deltas with base-manifest caches, Stage 3 chunked trees behind a Git boundary, in-memory staging validation for server actions, and path-bound metadata tables ([Access Control](access-control.md)).

## Non-Negotiable Invariants

### DO

* **Typed metadata (Milestone 1+):** Keep `MetadataStore` typed and indexed behind a narrow trait, hide raw row structs, and enforce `ProjectBlobs` ownership on every blob read and copy.
* **Table topology:** Keep `Operations` top-level (never interleaved under `Repositories`) and interleave only bounded co-read pairs (`TreeEntries`, `Workspaces`, and planned per-commit modified paths).
* **Retention and GC:** Reserve `ROW DELETION POLICY` TTLs for ephemeral tables. (Planned) Start repository deletion as a soft delete (Milestone 1 hard-deletes repositories synchronously in bounded batches), and gate core-table GC on reachability with a grace window or Phase 2 re-check.
* **Keying and binding:** Verify workspace-to-repository binding on every RPC accepting both IDs ([Hierarchy](hierarchy.md)). Starting in Milestone 1, key `Repositories` with opaque UUIDs or hash-distributed wide IDs (keeping `Projects` free of usernames and sequential counters) and prepend hash-shard prefixes to timestamp secondary indexes.
* **Wide directories (Milestone 1+):** Write entries in bounded batches under Spanner's 80,000-mutation and 100 MiB caps using children-first writes (non-parent interleaving) or `Trees.Ready` staging where `INTERLEAVE IN PARENT` requires the parent first so crashes never expose partial trees.
* **Bottom-up publishing (Milestone 1+):** Run lock-free read-only checks before short write transactions, keep normal `OpHeads` updates additive in one atomic transaction over fully content-addressed operations, and reserve exact-head CAS for `ReconcileOpHeads` and workspace updates.
* **Blob storage (Milestone 1+):** Store bulk bytes in commodity `BlobStore` behind a streaming trait and recompute digests server-side.
* **Caching (Milestone 1+):** Cache only stateless bytes or immutable handle metadata, fail open, and run authorization, ownership, and audit checks on every shared-cache hit.
* **Spanner hygiene:** Keep hot global rows, mutable counters, and keep-alives out of workspace writes, bound range scans (pinning one snapshot timestamp across paginated listings once planned snapshot-pinned pagination lands), and keep head, workspace, and validation reads strong (allow stale reads only for listings, or immutable objects with strong-read fallback on miss).
* **Path fields:** Preserve `path` on tree RPCs today, and add optional `path` fields on file and symlink RPCs in Milestone 1.

### DO NOT

* **Schema:** Replace `MetadataStore` with opaque `(scope, kind, digest) -> bytes` storage, add a project-wide change-ID index, or leak row structs across crates.
* **Topology and TTLs:** Interleave unbounded history under parent rows (including non-parent interleaving of `Operations` under `Repositories`) or apply `ROW DELETION POLICY` TTLs to `Operations` or other core history tables.
* **Keys and pointers:** Put usernames or sequential counters in project or repository primary keys, or ship flattened head pointers without profiling and invariant tests.
* **Wide directories:** Assume wide directories fit in one transaction, or ship chunked trees or inline packed subtrees before Stage 1 telemetry and Stage 2 pending-tree deltas.
* **Head updates:** Split head updates across transactions, use reject-only CAS for normal `UpdateOpHeads` or `PublishOperation` starting in Milestone 1, or drop sibling heads on mismatch.
* **Blob storage:** Inline bulk blobs by default starting in Milestone 1, couple draft blobs to workspace overlays, rely on proprietary external-blob DB extensions, or trust client file/tree hashes (or commit hashes starting in Milestone 1).
* **Caching:** Cache stateful SDK reader handles, put a read cache ahead of authorization, ownership, or audit checks, serve one principal's or tenant's cached objects to another, or cache permission-denied responses in an object cache.
* **Scans:** Run unthrottled full-table analytical or consistency scans against serving database instances.
