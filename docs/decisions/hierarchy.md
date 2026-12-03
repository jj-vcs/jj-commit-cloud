# Project, Repository, and Workspace Hierarchy

## Summary

JJ Server divides commit storage into three scopes so unrelated codebases and agent fleets do not collide or require key migrations later. A Project holds immutable objects and sets the confidentiality boundary, a Repository owns one operation log, views, bookmarks, and sharing state, and a Workspace tracks a working-copy checkout.

* Repositories use wide opaque IDs instead of owner-prefixed or sequential keys. Display aliases stay independent, workspace names stay repository-scoped, and workspace ownership stays mutable.
* Every RPC taking both a repository ID and a workspace identifier verifies their binding. Planned lifecycle work adds single-owner transactions and snapshot-pinned pagination.
* Concurrent agents run in separate Repositories inside one Project with eager indexing off (`jj-server.sync-project-commits = false` or `JJ_SERVER_SYNC_PROJECT_COMMITS=0`) to avoid *O*(*N*<sup>2</sup>) fan-out. Change IDs remain repository-scoped.
* Core history never uses plain row-deletion TTLs. Planned, unvalidated lifecycle targets add pre-allocation quotas with negative caches (`FAILED_PRECONDITION`), soft-delete holds, and reachability-based GC.
* Milestone 1 shares work across Repositories by commit ID. Repository Groups are an early additive design, and Global Bookmarks and upstream Independent Workspaces are unshipped proposals. Access control and provenance live in [Access Control](access-control.md).

## Context and Constraints

A JJ Server cluster serves three workloads on shared storage: unrelated codebases that must stay isolated, developers switching across checkouts (laptop, remote workstation, cloud IDE), and concurrent coding agents authoring commits on one codebase without saturating one operation log.

Dropping a tier or folding identity into keys breaks later. Collapsing Repository into Workspace breaks headless views, debugging clones, and multi-machine checkouts. Omitting Project blocks multi-tenant confidentiality and forces key rewrites. Sequential per-user counters serialize automation bursts, and inferring ownership from the caller blocks cross-user collaboration.

Running mutating coding agents as sibling workspaces on one Repository contends on one operation-head row. In this project's SQLite prototype benchmark, that row saturates at roughly 1 to 1.5 commits per second, causing criss-cross merges, stale-workspace errors, commit divergence, and leaked `jj undo` state. Separate per-agent Repositories remove contention, but eager project-wide commit indexing across *N* peers scales work at *O*(*N*<sup>2</sup>).

## Decision

### Three Hierarchy Scopes

Immutable history, mutable views, and materialized checkouts stay separate (see [Data Model](../data-model.md)).

A Project owns one codebase's commit graph, directory trees, symlinks, and project-level blob ownership. Unrelated codebases use separate Projects with disjoint graphs and no cross-project visibility, even when identical bytes deduplicate in Cloud Storage. Inside a Project, sibling Repositories read immutable objects by object ID with zero copying. Codebases needing concealed existence, commit messages, authorship, or history need separate Projects, because Merkle tree hashes leak edits and hiding descriptions breaks splits and rebases inside a shared DAG.

A Repository belongs to one Project and owns one operation log, active operation heads, views (visible heads, bookmarks, and working-copy pointers), and the sharing boundary. Sibling Repositories share commits, trees, and blobs without copying while keeping independent bookmarks and undo history. Zero-workspace Repositories support exact-operation debugging clones, CI or browser orchestrators, and histories that outlive deleted checkouts.

A Workspace belongs to one Repository and tracks a local, remote, or virtual checkout: commit ID, last observed operation ID, multi-sided conflict trees and labels, sparse patterns, and mutable owner identity. Separating Workspaces from Repositories supports multi-machine checkouts and reserves a container for future per-workspace operation logs.

<!--
Diagram styling and update instructions:
- Compact Mermaid flowchart TD (<= 3 nodes per rank) with rounded nodes, curvy basis arrows, and Light/Dark-adaptive translucent fills matching README.md (no theme override): solid indigo (#4051B5 / #6C7EE1) for Projects, medium blue (#4C7BD924 / #4C7BD9) for Repositories, subtle blue (#4C7BD90F / #4C7BD9) for Workspaces, and #4C7BD9 arrows.
- To update: edit node or edge declarations below and preview the rendered Mermaid block in Markdown.
-->
```mermaid
%%{init: {"themeVariables": {"fontSize": "12px"}, "flowchart": {"curve": "basis", "nodeSpacing": 18, "rankSpacing": 32, "padding": 8}}}%%
flowchart TD
    classDef project fill:#4051B5,stroke:#6C7EE1,stroke-width:1.5px,color:#FFFFFF,rx:10,ry:10;
    classDef repo fill:#4C7BD924,stroke:#4C7BD9,stroke-width:1.5px,rx:10,ry:10;
    classDef ws fill:#4C7BD90F,stroke:#4C7BD9,stroke-width:1.5px,rx:10,ry:10;

    ProjK("Project: kernel<br/>Isolated Commit Graph"):::project
    ProjW("Project: webapp<br/>Shared Immutable Pool"):::project

    RepoK("Repo: opaque-id-k1<br/>OpLog and Views"):::repo
    RepoH("Repo: opaque-id-h1<br/>Human OpLog and Bookmarks"):::repo
    RepoAg("Repos: opaque-id-a1..aN<br/>1 Private OpLog per Agent"):::repo

    WsK("Workspace: default<br/>owner: bob"):::ws
    WsH("Workspaces: laptop, remote<br/>owner: alice"):::ws
    WsAg("Workspace: default<br/>owner: agent-i"):::ws

    ProjK --> RepoK --> WsK
    ProjW --> RepoH
    ProjW --> RepoAg
    RepoAg -.->|"Commit ID handoff"| RepoH
    RepoH -->|"1:N workspaces"| WsH
    RepoAg -->|"1:1 default"| WsAg

    linkStyle default stroke:#4C7BD9,stroke-width:1.5px
```

### Keys and Namespaces

Packing owner names or sequential counters into primary keys creates hot splits, blocks ownership transfer, and risks 32-bit truncation. One relational registry keeps three identifiers separate:

1. **Wide opaque repository ID:** Each Repository uses an immutable wide ID (UUIDv4 or 64-bit/128-bit bit-interleaved timestamp-plus-random) across tables, RPCs, and references, with no sequential per-user counters or owner usernames in primary keys. Keying Repositories by `(RepoId)` with a required Project column and project secondary index spreads writes across Cloud Spanner splits (see [Storage](storage.md)) and simplifies ownership transfer. The trade-off is reading the repository row before checking repository ACLs instead of authorizing from the request key alone. As an explicit, temporary Milestone 1 exception, the opt-in `--auth-enforce-actor-repo-suffix` server flag requires OIDC actor callers to pass an explicit `repo_id` matching `<alnum>_<namespace>_<actorName>` on repository-scoped writes (omitted `repo_id` is rejected for OIDC actors when the flag is enabled, while non-actor callers or default mode still allocate UUIDv4). The schema itself keeps no owner key columns, and this naming guard is meant to be replaced once non-versioned Repository ACLs land ([Access Control](access-control.md)).
2. **Independent repository alias:** Optional mutable display names scope to a project or owner namespace. Point reads with per-entry caches replace monolithic per-owner alias list caches, which thrash during bursts. Aliases never tie to workspace names by string equality, and a null alias never means deleted.
3. **Repository-scoped workspace key with mutable owner:** On Spanner, interleaved Workspaces match their parent Repositories' primary-key prefix: `(RepoId, WorkspaceName)` in Milestone 1. If external handles must survive renames, Workspaces can key by `(RepoId, WorkspaceId)` with a unique `(RepoId, WorkspaceName)` constraint. If Repositories promote to `(ProjectId, RepoId)`, Workspaces advance to `(ProjectId, RepoId, WorkspaceName)`. Keeping owner identity out of the key matches jj's view model and avoids colliding default workspaces on shared Repositories. A mutable non-key column stores arbitrary human, agent, or service-account IDs (including hyphens and digits). Workspace names stay repository-scoped because every Repository creates a default workspace, while VFS mounts disambiguate project, repository, and workspace. Every RPC taking both a repository ID and a workspace ID or checkout handle verifies their binding before reading or mutating state, blocking a caller authorized on one repository from targeting another.

### Workspace Lifecycle Mutations

Split ownership between client and server causes ghost workspace labels, stale alias conflicts, and diverging op-log forgets. Each lifecycle mutation (create, rename, scoped alias release, or delete-plus-forget) has one transaction owner per caller, updating only known typed index entries atomically and avoiding blind fan-out deletes. When the server owns a CLI-started mutation, the client refreshes its operation heads before the next command so read-your-writes holds.

Initialization operations preserve predecessor links for `jj evolog`. Repo-wide and commit-scoped metadata, such as target branch mappings, stay outside workspace state. Listing RPCs read the registry without working-copy snapshots (`jj workspace list --ignore-working-copy`), and paginated listings pin one snapshot timestamp across pages, allowing bounded-stale reads to avoid hot tablets. Server-aware hooks connect `jj workspace add` and `jj workspace rename` to the remote registry. Separate hooks for `jj workspace forget` and `jj workspace remove` keep forgetting a workspace, removing a checkout, cloning a Repository, and deleting a Repository distinct.

### Planned Lifecycle and Garbage Collection

The lifecycle state machine, quota caching, ephemeral tiers, and background collector below are planned targets not yet validated in code. Because unnamed Repositories start without an alias, lifecycle state lives in dedicated columns rather than a null alias.

Checking quotas before allocating resources or writing rows prevents failed rollbacks from leaking workspaces. Over-limit bursts hit a short-TTL negative cache, invalidated on delete and kept separate from authorization caches, returning non-retryable `FAILED_PRECONDITION` errors instead of full-table scans (see [Portability and Scale](portability-and-scale.md)). TTL-tagged ephemeral Repositories receive higher burst quotas to reward bounded lifetimes.

Repositories track a lifecycle state of active, expiring, or deleted, a monotonic version token, and an optional expiration timestamp. Deletion starts as a soft delete, hiding the Repository from listings and blocking writes for a recovery window. Before hard erasure, the server confirms no active alias or review reference pins it.

Plain row-deletion TTLs are unsafe on operations and other core history tables: expiring rows can delete an idle repository's live head or an object a concurrent write just validated. Reclaim core history only by reachability, paired with a grace window, snapshot epoch, or in-transaction re-check so lock-free write validation and `jj undo` never see disappearing objects. Background workers purge soft-deleted rows in bounded, rate-capped batches within transaction mutation caps, re-verifying state and version token inside each hard-delete transaction so delayed jobs never erase a restored Repository. Repo-scoped rows such as op heads, operations, workspaces, and repo-scoped views purge once eligible. Shared Project objects, including commits, trees, symlinks, blobs, and project-scoped views if adopted per [Storage](storage.md), reclaim only once unreferenced across the Project.

### Agent Swarms and Cross-Repo Visibility

Concurrent coding agents run in separate lightweight Repositories inside one Project, each with one default Workspace. This keeps operation-head writes uncontended (see [Oplog Reconciliation](oplog-reconciliation.md)) while sharing immutable commits by commit ID. Agent clusters avoid tight per-user caps and linear alias scans so thousands of ephemeral Repositories scale without throttling. Browser and documentation quick edits reuse one deterministic quick-edit Workspace on a default Repository, snapshotting prior work and starting from head so abandoned drafts do not leak zombie Workspaces.

Multi-workspace human checkouts share bookmarks, visible heads, and operation history safely when each workspace stays on a disjoint branch or only reads shared ancestors. Upstream jj guards `jj undo` and `jj redo` across workspaces behind `--allow-cross-workspace`, while `jj op restore` still affects sibling workspaces. Rewriting shared ancestors causes commit divergence across siblings. Marking sibling working copies immutable as a workaround can make `jj new` create unexpected empty commits, and full immutable sibling working-copy support remains an open upstream proposal.

Large shared Projects disable eager cross-repository indexing in the client commit-index backend via `jj-server.sync-project-commits = false` or `JJ_SERVER_SYNC_PROJECT_COMMITS=0`. Opt-out mode indexes only visible heads and requested commit IDs on demand, avoiding *O*(*N*<sup>2</sup>) amplification across *N* peers while keeping watermark sync for smaller teams. Change IDs stay repository-scoped. Do not build a Project-wide change-ID index. Refer to landed or shared changes by commit ID or stable review ID, and treat cross-repository change-ID semantics as an open question.

Cross-repository visibility layers on top of this hierarchy without changing it. Milestone 1 uses commit-ID handoff. Repository Groups are an early additive design for read-only views with no read or follow ACL of their own. Global Bookmarks and upstream Independent Workspaces remain unshipped exploratory proposals.

**Concrete scenario (planned):** Five hundred agents start TTL-tagged ephemeral Repositories with opaque UUIDv4 IDs under Project webapp (`jj-server.sync-project-commits = false`). Agent 42 writes commit c9a1 to its own operation log and sends c9a1 to Alice. Alice's laptop checkout fetches c9a1 with zero copying while her remote checkout stays untouched. An over-limit burst hits the separate short-TTL negative quota cache and fails with `FAILED_PRECONDITION`. After expiration, Agent 42's Repository enters soft-delete. Background GC re-verifies state and version token before purging repo-scoped rows while keeping c9a1 for Alice, aborting if restored.

### Access-Control Boundary

Security and multi-actor governance live in [Access Control](access-control.md). Milestone 1 enforces `ProjectBlobs` ownership isolation and first-writer commit provenance.

In the planned architecture (unimplemented and unvalidated), Project ACLs protect immutable-object confidentiality. Non-versioned Repository ACLs sit outside the jj operation log so `jj undo` and `jj op restore` never revert revocations. Multi-actor governance adds delegated identity, source-read checks on copy or clone, immutable-revision agent tokens, deterministic server-side policy gates, and stable Review IDs decoupled from mutable jj change IDs.

## Considered Options and Trade-Offs

### Hierarchy and Keying Models

| Option | Scoping and Keying | Strengths | Trade-Offs |
| :--- | :--- | :--- | :--- |
| **Three-tier Project, Repository, Workspace with opaque IDs (Chosen)** | Project owns immutable objects; Repository owns OpLog and views; Workspace tracks checkouts. | Zero-copy swarm sharing, multi-workspace checkouts, headless repos, no key migrations. | One Repository row per agent. Server reads the repo row before checking repo ACLs. |
| **Collapse Repository into Workspace** | Each Workspace owns an OpLog inside a Project. | Drops one table in single-workspace prototypes. | Breaks zero-workspace clones, CI/browser views, and shared bookmarks; forces primary-key rewrites later. |
| **Omit Project upfront** | Each Repository owns an isolated pool or shares one cluster pool. | Simpler single-tenant schema. | Blocks zero-copy handoff (isolated) or confidentiality (shared). Adding a tenant key prefix forces migrations. |
| **Owner-embedded or sequential per-user keys** | Keys embed owner principal or a per-user counter. | Authorizes owner-scoped requests before reading storage (owner prefix); human-readable keys. | Sequential counters serialize bursts and risk 32-bit truncation; owner prefixes complicate ownership transfer and callers. |

### Cross-Repository Visibility Models

| Model | Mechanism | Strengths | Trade-Offs |
| :--- | :--- | :--- | :--- |
| **Commit-ID Handoff (Milestone 1)** | Exchange commit IDs across isolated Repositories in one Project. | Zero extra schema, zero op-log contention, zero *O*(*N*<sup>2</sup>) discovery. | Needs an orchestrator or side channel; no continuous peer discovery. |
| **Repository Groups (Early Additive Design)** | Members publish heads; followers subscribe read-only via local aliases (no group read/follow ACL). | Zero op-log contention, clean `jj undo`, independent ACLs, zero upstream changes, bounded-stale discovery. | JJ Server-specific primitive; busy-group noise; cross-repo change IDs stay separate. |
| **Global Bookmarks (Unshipped Proposal)** | Project-scoped refs updated via CAS fast-forwards (`--force` for rebases) and per-ref ACLs. | Serves small collaborative teams needing one shared integration branch. | Needs per-ref concurrency and write ACLs; unsuited for large swarms. |
| **Upstream Independent Workspaces (Unshipped Proposal)** | Workspaces inside one Repository own separate OpLogs queried via `at_workspace(ws, revset)`. | Unified local and remote model; workspace-scoped ACLs in one Repository. | Weakens one-OpLog-per-Repository; needs evolution, bookmark sync, and upstream work. |

## Current Implementation vs. Planned Evolution

### On `main` Today (Milestone 1)

* **Three-tier schemas:** Spanner, PostgreSQL 17, and SQLite store Projects, Repositories keyed by `(RepoId)` with a Project index, repository-scoped Views keyed by `(RepoId, ViewId)`, and Operations. Workspaces key by `(RepoId, WorkspaceName)` with a mutable non-key `User` column, interleaved in Repositories with `ON DELETE CASCADE` on Spanner and cascading foreign keys on PostgreSQL. Display names use a non-unique index on Spanner and an unindexed column on PostgreSQL and SQLite.
* **Registration and hard delete:** `BackendService` validates project and repository identifiers, defaults `project_id`, and allocates UUIDv4 when IDs are omitted (except when opt-in `--auth-enforce-actor-repo-suffix` is enabled, where OIDC actors must supply an explicit `<alnum>_<namespace>_<actorName>` `repo_id` as a temporary guard superseded by Repository ACLs). Repository deletion runs bounded synchronous hard deletes preserving shared Project objects: bounded child batches on Spanner, single-transaction `ON DELETE CASCADE` under a PostgreSQL advisory lock, and single `IMMEDIATE` transactions on SQLite.
* **Workspace RPCs and CLI:** `WorkspaceService` enforces write-before-publish checks, conflict labels, empty sparse-pattern flags, `expected_operation_id` CAS, and paginated listing (count and 2 MiB caps). The working-copy adapter publishes after local commit and renames via upsert-then-delete. The CLI exposes `jj server workspace list`, `jj server workspace status`, and `jj server workspace delete` without forgetting workspaces in the op log.
* **Swarm indexing opt-out:** The client commit-index backend defaults to watermark sync and supports on-demand indexing via `jj-server.sync-project-commits = false` or `JJ_SERVER_SYNC_PROJECT_COMMITS=0` with CLI commit-ID hints.

### Planned Evolution

* **Tenant keys and opaque handles:** Advance interleaved Workspaces to `(ProjectId, RepoId, WorkspaceName)` if Repositories promote to `(ProjectId, RepoId)`. Add opaque `WorkspaceId` handles with a unique `(RepoId, WorkspaceName)` constraint if external handles must survive renames.
* **Atomic workspace workflows and aliases:** Add single-owner atomic rename and delete-plus-forget, plus scoped repository aliases backed by per-entry point-lookup caches.
* **Snapshot-pinned pagination:** Add a pinned read timestamp to workspace cursors (currently `workspace_name`) and paginated repository listings.
* **Lifecycle, quotas, and GC (planned, unproven):** Add Repository lifecycle state, version token, and expiration columns, soft-delete holds, pre-allocation quotas with separate short-TTL negative caches returning `FAILED_PRECONDITION`, TTL-tagged ephemeral tiers, and reachability-based, version-checked background GC.
* **CLI hooks and additive visibility:** Wire upstream `jj workspace` subcommands to the remote registry, and add Repository Groups as an early additive design or Global Bookmarks as an unshipped proposal in additive tables.
* **Repository Groups ACL and cascade rules:** Cascade deletes from parent groups and repositories onto membership and follow rows. Require membership in both current and proposed writer ACLs on ACL updates so admins cannot orphan a group, and keep follow mutations owner-only unless a follow ACL is designed.

## Non-Negotiable Invariants

### DO

* Keep Project, Repository, and Workspace separate across schemas, RPCs, and clients.
* Key Repositories by stateless wide opaque IDs, keep aliases independent of workspace names, and (from Milestone 1) match interleaved Workspaces key prefixes to Repositories.
* Store workspace owner identity as a mutable non-key attribute accepting arbitrary human, agent, and service-account principals, with repository-scoped workspace names (from Milestone 1).
* Verify workspace-to-repository binding on every RPC taking both a repository ID and a workspace identifier or checkout handle.
* Assign one transaction owner per caller for create, rename, alias release, and delete-plus-forget, refreshing client heads when a CLI-started mutation runs on the server (Planned Evolution).
* Update only known typed index entries during workspace mutations, and keep repo-wide and commit-scoped metadata out of workspace state (Planned Evolution).
* Serve listing RPCs without working-copy snapshots, and pin one snapshot timestamp across pages once snapshot-pinned pagination lands (Planned Evolution).
* Start long-lived Repository deletion as a soft delete, and keep quota negative caches separate from authorization caches (Planned Evolution).
* Isolate concurrent coding agents in separate Repositories inside one Project. From Milestone 1, disable eager project-wide commit sync (`jj-server.sync-project-commits = false` or `JJ_SERVER_SYNC_PROJECT_COMMITS=0`) for large swarms.
* Enforce immutable-object confidentiality at the Project boundary, and store Repository ACLs outside the jj operation log once they land, per [Access Control](access-control.md).

### DO NOT

* Collapse Repository into Workspace or omit Project isolation.
* Embed owner usernames, principals, or sequential counters in new Repository or Workspace schema primary keys (the opt-in Milestone 1 `--auth-enforce-actor-repo-suffix` naming guard is a temporary application-level exception superseded by Repository ACLs), or treat a null alias as deletion.
* Cache monolithic per-owner alias lists (use per-entry point-lookup caches).
* Fan out blind deletes across unknown indexes, or allow dual client-and-server forget paths to race on the op log.
* Trigger working-copy snapshots during listings, or span unpinned timestamps across pages once snapshot-pinned pagination lands (Planned Evolution).
* Put plain row-deletion TTLs on operations or other core history tables.
* Reclaim shared Project objects still referenced by sibling Repositories, or reclaim them without a grace window, snapshot epoch, or in-transaction re-check.
* Build a Project-wide change-ID index for cross-repository lookup. Change IDs are repository-scoped, so refer to landed or shared changes by commit ID or review ID.
* Colocate mutating coding agents on one shared operation log.
