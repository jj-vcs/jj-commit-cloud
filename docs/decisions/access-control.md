# Access Control and Multi-Actor Governance

## Summary

JJ Server isolates immutable objects by Project even when physical bytes deduplicate across Projects in BlobStore. Codebases that need hidden commit messages, authors, graph topology, or directory structure belong in separate Projects.

* Optional within-project path restrictions layer onto deduplicated storage using path-bound file and symlink tables, canonical path normalization, and optional `path` fields on file, symlink, and tree RPCs. Concealing directory structure inside one Project (Merkle-opaque trees) is unproven.
* Server caches stay per request by default. Any optional shared read cache (unproven) checks authorization, ownership, and audit logs before every hit. Object caches never store permission-denied results, and local caches partition by verified stable caller identity.
* Planned Repository ACLs sit outside jj's operation log so `jj undo` and `jj op restore` cannot undo revocations. Copy, clone, and metadata RPCs share the same authorization middleware, and RPCs taking both a repository ID and a workspace ID verify that binding.
* Milestone 1 stamps immutable first-writer provenance outside Git hashes. Planned governance adds dual-identity proxy checks, short-lived, least-privilege agent tokens pinned to immutable revisions, and deterministic server approval gates instead of LLM prompts.
* Planned code-review services keep review state in separate typed tables that point stable Review IDs at immutable Commit IDs atomically without copying objects.

## Context and Constraints

One JJ Server cluster hosts unrelated codebases, developers, cloud IDEs, gateways, and coding-agent swarms on shared storage. Sibling Repositories in one Project share immutable objects by digest without copying packfiles (see [Hierarchy](hierarchy.md)), yet knowing a digest from another Project or restricted path must never grant read access. Because `jj undo` and `jj op restore` reverse versioned history, permissions stored there would let history recovery undo revocations. Read caches cannot sit ahead of authorization or audit checks without leaking restricted content. Delegated agents acting for humans through proxies also need distinct human, agent, and approval identities that preserve Git hashes.

## Decision

### Project Confidentiality

Because one cluster stores physical bytes in a shared BlobStore (Cloud Storage, S3, or local disk), knowing a blob digest from another codebase must not grant read access. The Project is therefore JJ Server's confidentiality boundary for immutable VCS objects. The server keys commits, trees, symlinks, and ProjectBlobs records by Project ID across Cloud Spanner and sibling stores (see [Storage](storage.md)), while deduplicating physical bytes by digest. Every object read verifies both Project read permission and Project ownership of the digest, so a hash from Project Q grants no access through Project P. RPC handlers reach storage only through an authorized store boundary, never raw database or object-store handles.

Upload endpoints close cross-project existence oracles by requiring raw bytes or verified read permission on a Project already owning that digest. Copy, clone, and transplant RPCs authorize reads on every source object or workspace before referencing digests in a destination. Commit messages, authors, and parent links stay at Project scope for zero-copy handoff, because hiding commit text on a shared DAG breaks on splits, rebases, and mixed-path commits. Codebases needing hidden messages, authors, or change existence must use separate Projects.

### Within-Project Path Restrictions

ProjectBlobs ownership suffices when all Project readers share full file visibility. Under subdirectory restrictions inside one Project, bare digest lookup fails: any caller reading commits and parent trees can harvest a restricted digest and fetch its payload. Accepting an unverified path also fails unless the server proves the digest belongs at that path. Tree writes must also reject attaching an existing digest under an unrestricted path without source read access or raw byte upload.

Planned within-project path restrictions keep BlobStore deduplicated and add binding tables keyed by `(ProjectId, BlobId, FilePath)` for files and `(ProjectId, SymlinkId, FilePath)` for symlinks. Before any path ACL, binding, or path-prefix token check, the server normalizes the path and rejects leading or trailing `/`, `//`, `.` or `..` path components, `\0`, and empty paths on file and symlink RPCs (root trees use `""`). Reads check the binding table to prove path ownership, and tree writes enforce path-bound existence. Upload deduplication checks both the binding and caller read permission on that path, requiring raw bytes otherwise to close restricted-file existence oracles.

Dynamic bindings let operators tighten directory policies retroactively without backfilling history and keep per-path audits and selective obliteration exact. Path policies live in dedicated database tables, never snapshotted trees, and persist after directory deletion so historical revisions stay restricted. When planned global or selective obliteration lands, logical-to-physical blob indirection (see [Storage](storage.md)) keeps obliteration from rewriting immutable file, tree, or commit hashes.

Upstream jj's backend trait already passes repository paths into file, symlink, and tree calls. Tree, file, and symlink RPCs carry optional `path` fields on `main` so path restrictions roll out without wire breaks.

Concealing filenames, directory layout, and child hashes inside one Project (Merkle-opaque trees) is unproven. Codebases needing hidden structure or commit metadata should use separate Projects. A Merkle-opaque design would need `(ProjectId, TreeId, DirectoryPath)` bindings, path-bound tree validation against subtree smuggling, opaque diff and conflict rendering, and ACL-filtered revsets and modified-path indexes. It would also need all-or-nothing tree denial, never stripping entries under one tree ID, since clients verify digests and cache by ID. Even then, editing a restricted subtree changes its parent tree hash, so hiding change activity or commit text still requires a separate Project.

### Caching Behind Authorization

Virtual filesystems and agents rely on caches to hide object-store latency, but caching ahead of authorization leaks restricted objects and skips audit logs. Per-request server caches are the proven baseline: they drop state when an RPC ends, avoiding cross-principal leaks and invalidation bugs. Any optional shared cross-request server read cache is unproven. If enabled, the server must run authorization, ownership checks (ProjectBlobs or path-bound metadata), and audit logging before every hit, never cross-serving principals or tenants. Metadata caches speeding up ownership lookups must also sit behind authorization and audit gates.

Object caches store only successful responses and never cache permission-denied results, even for one principal, so a newly authorized caller succeeds on retry. Short-TTL quota negative caches stay separate from authorization. Authentication caches, such as Kubernetes TokenReview positive and short-TTL invalid-credential negative caches, stay bounded, short-TTL, and keyed by token digest rather than raw secrets.

Following [Process Boundaries](process-boundaries.md), multi-credential workstation caches partition lookups, authorization markers, and singleflight coalescing by upstream server, scope, and verified stable caller identity instead of raw rotating bearer tokens. Local caches never trust unverified client JWT claims. For path-restricted tenants, local caches either include canonical `path` in both L1 and L2 authorization markers or disable local caching altogether.

<!--
Diagram styling and update instructions:
- Mermaid flowchart TD with rounded nodes, curvy basis arrows, storage cylinder, and Light/Dark-adaptive translucent fills (no theme override): subtle blue (#4C7BD90F / #4C7BD9) for incoming requests, solid indigo (#4051B5 / #6C7EE1) for the active auth/ACL gate, dashed subtle blue for planned non-versioned Repository ACLs, warm amber (#E07A3824 / #D9732B) for versioned OpLog state, medium blue (#4C7BD924 / #4C7BD9) for ownership metadata, dashed soft violet (#8E6CC424 / #8E6CC4) for optional unproven read cache, sky-blue cylinder (#2F9FDF24 / #2F9FDF) for physical BlobStore, and #4C7BD9 arrows.
- To update: edit node labels or edges below; keep flowchart TD narrow for page readability.
-->
```mermaid
%%{init: {"themeVariables": {"fontSize": "13px"}, "flowchart": {"curve": "basis", "nodeSpacing": 20, "rankSpacing": 36, "padding": 10}}}%%
flowchart TD
    classDef client fill:#4C7BD90F,stroke:#4C7BD9,stroke-width:1.5px,rx:10,ry:10;
    classDef gate fill:#4051B5,stroke:#6C7EE1,stroke-width:1.5px,color:#FFFFFF,rx:10,ry:10;
    classDef planned fill:#4C7BD90A,stroke:#4C7BD9,stroke-width:1.5px,stroke-dasharray:5 4,rx:10,ry:10;
    classDef cache fill:#8E6CC424,stroke:#8E6CC4,stroke-width:1.5px,stroke-dasharray:5 4,rx:10,ry:10;
    classDef meta fill:#4C7BD924,stroke:#4C7BD9,stroke-width:1.5px,rx:10,ry:10;
    classDef oplog fill:#E07A3824,stroke:#D9732B,stroke-width:1.5px,rx:10,ry:10;
    classDef blob fill:#2F9FDF24,stroke:#2F9FDF,stroke-width:1.5px;

    Req("Incoming gRPC Request<br/>Caller Identity /<br/>Planned Scoped Token"):::client
    Gate("Auth, ACL, and Audit Gate<br/>Runs Ahead of Every Cache"):::gate

    RepoAcl("Non-Versioned Repository ACLs<br/>Planned: Outside OpLog,<br/>Immune to jj op restore"):::planned
    OpLog("Versioned OpLog and Views<br/>Reversible via<br/>jj undo / jj op restore"):::oplog

    Ownership("ProjectBlobs &<br/>Path-Bound Metadata<br/>Verify ProjectId, Id[, FilePath]"):::meta
    Cache("Optional Shared Read Cache<br/>Unproven: Authorized Per-Hit;<br/>OK-Only; No Cached Denials"):::cache
    BlobStore[("Deduplicated Physical BlobStore<br/>Cloud Storage / S3 / Local Disk")]:::blob

    Req --> Gate
    Gate -->|"Check Mutable-State ACL"| RepoAcl
    RepoAcl -.->|"Guards Access"| OpLog
    Gate -->|"Verify Ownership"| Ownership
    Ownership -->|"Lookup Verified Digest"| Cache
    Cache -->|"Cache Miss"| BlobStore

    linkStyle default stroke:#4C7BD9,stroke-width:1.5px
```

### Non-Versioned Repository ACLs

Storing mutable repository permissions inside jj's operation log would let `jj undo` or `jj op restore` revert an access revocation. Planned Repository ACLs (not yet built or validated) therefore live in separate non-versioned tables outside the operation log and govern mutable repository state: operation logs, views, bookmarks, and workspaces. Project ACLs continue to protect immutable objects.

Owner and collaborator lists sit as mutable non-key attributes rather than inside opaque repository primary keys (see [Hierarchy](hierarchy.md)). Opaque IDs simplify keys and ownership transfer, at the cost of reading the repository row before checking access. Any RPC taking both a repository ID and a workspace ID verifies that binding before reading or mutating state. Copy, clone, and transplant endpoints check source read access alongside destination write access. Auxiliary metadata RPCs across backend, operation-store, and workspace services run through the same authorization middleware and scrub denied paths and keys, covering workspace listings, commit and change prefix lookups, and operation queries.

Gating reads on mutable repository state is unproven beyond write-only repository permissions. Initial Repository ACL rules keep the repository owner, and the delegating human for personal-agent repositories, as non-revocable implicit writers. They should start with individual principal grants before group grants, which widen transitive blast radius. Revoking an ACL blocks future server access, though it cannot erase local checkouts or exported commits. Isolating untrusted writers requires separate Repositories today, or independent per-workspace operation logs later.

### Delegated Identity and Approval Gates

Coding agents authenticate as machine principals through proxies while acting for human owners. Governance separates calling actor identity, controlling-human delegation, and repository ownership without breaking Git hash parity.

In Milestone 1, the server stamps immutable first-writer provenance on commit writes. The auth layer strips client `actor-sub` and `actor-uid` keys, even for static-token and unauthenticated callers, and stamps verified OIDC or Kubernetes claims. The hash validator excludes commit external IDs from canonical Git hashing (SHA-1 today, planned SHA-256), preserving Git commit IDs. Because commit writes are content-addressed and first-writer-wins on `(ProjectId, CommitId)`, those IDs record who first ingested the commit and never overwrite.

Remaining multi-actor controls are planned target architecture, not yet implemented or validated:

Behind gateways, IDEs, or orchestrators, storage authorization checks the intersection of the delegated end-user (or controlling-human) principal and the calling tool's scope, never trusting proxy transport identity alone. Diagnostic and LLM intermediaries never fetch source under privileged credentials to filter on the client.

Short-lived agent tokens carry coarse capability scopes: read, write-draft, approve, and submit. They also carry cryptographically signed bounds for project, repository, workspace, canonical path prefix, and revision horizon. Coding agents receive only read or write-draft scopes, never self-approval or unreviewed submit. Horizon-capped tokens pin to immutable commit or tree IDs and reject floating head, bookmark, and unpinned history reads on upstream or shared repositories. The agent can still read its own sandbox operation log and descendants.

Policy gates run in deterministic server code, never in LLM prompts over untrusted commit text. Commit author rules, path scopes, two-party human review rules, and blocks against an agent self-approving for its owner evaluate authenticated RPC caller identities, controlling-human delegation links, and signed review records, never commit author fields or external IDs alone. For path-restricted write identities, the server checks only paths changed by the request at the RPC or action boundary before working-copy or operation-head state moves. It never scans every path at commit finalization after checkout state has advanced.

**Concrete scenario (planned):** A developer launches a coding agent in opaque repository repo-7f3c9a12 with a short-lived write-draft token pinned to upstream commit 9f3a. Floating head reads on shared repositories fail closed. The agent uses its sandbox operation log, reads under 9f3a, and writes a draft commit claiming human approval in its description. Ahead of all caches, the auth gate validates the token, checks non-versioned repository ACLs, stamps first-writer `actor-sub` and `actor-uid` outside the Git hash, and links the controlling human. Deterministic server policy ignores the description, checks authenticated caller and delegation links, and requires an independent human reviewer. Revoking the ACL survives `jj op restore`.

### Decoupled Code Review Publication

Storing review state in untyped VCS tag bags loses schema invariants and couples reviews to mutable jj change IDs. In the planned target architecture (not yet implemented or validated), code-review services store review state in separate typed relational tables outside JJ Server's VCS tables (see [Storage](storage.md)). Publishing authorizes caller read access on the target commit and Project before writing an atomic zero-copy pointer from a stable Review ID to an immutable Commit ID, pinning it against garbage collection. Decoupling Review IDs from mutable jj change IDs shields private drafts and keeps rebases, amendments, and splits from corrupting reviews.

## Considered Options and Trade-Offs

| Access Model | Authorization Unit | Physical Sharing | Metadata Cost | Confidentiality Boundary |
| :--- | :--- | :--- | :--- | :--- |
| Project-only CAS (Milestone 1 default) | ProjectBlobs `(ProjectId, BlobId)` + Project ACL (planned) | Global BlobStore deduplication | Low: one row per Project blob | Full Project isolation; shared read trust within a Project |
| File and symlink path restrictions (planned additive) | Project ACL + `(ProjectId, BlobId/SymlinkId, FilePath)` | Global BlobStore deduplication | Moderate: per-path bindings, path-checked uploads and trees | Hides restricted file and symlink contents; filenames and commit text stay visible |
| Merkle-opaque trees (planned optional, unproven) | Project ACL + `(ProjectId, TreeId, DirectoryPath)` + file/symlink bindings | Global BlobStore deduplication | High: anti-smuggling writes, all-or-nothing denial, opaque diffs, filtered revsets | Hides contents, filenames, and layout; parent churn and commit text still leak activity |

Rejected anti-patterns across these boundaries:

* **Static security-zone tags on blobs:** Retroactive tightening requires history backfills and complicates per-path audits and selective obliteration.
* **Versioned ACLs in views, op logs, or trees:** `jj op restore` reverts revocations, and staged deletes of ACL files destabilize writes.
* **Read caches ahead of auth, audit, or ownership:** Cache hits bypass permission and ownership checks and drop audit trails.
* **Caching permission-denied results in object caches:** Cached denials block newly authorized callers until eviction, even within one principal.
* **Single-identity proxy trust:** Trusting proxy transport identity drops delegated user or tool restrictions.
* **Floating-head agent tokens:** Floating heads let concurrent branch advances widen an agent's read horizon.
* **LLM-prompt approval gates:** Untrusted commit text can spoof prompt-evaluated approvals.
* **Untyped VCS-tag reviews:** Untyped tag bags lose schema invariants and couple reviews to mutable change IDs.

## Current Implementation vs. Planned Evolution

**On `main` today (Milestone 1):**

* **Multi-mode gRPC auth:** Constant-time SHA-256 static Bearer tokens, OIDC JWT verification (singleflight-refreshed JWKS), Kubernetes TokenReview, and HMAC-SHA256 commit-scoped read-only tokens (`jjscs1.*`, via `--commit-token-secret` or `--commit-token-secret-file`) run before storage handlers. `CommitTokenAuthority` and `ServerAuthLayer` authenticate `jjscs1.*` tokens and restrict them to `/jj_server.v1.Workspaces/{Checkout,ReadTree,ReadBlob}`; handler-level commit reachability enforcement ships with those `Workspaces` read handlers. Non-loopback binds fail closed unless auth or `--allow-unauthenticated` (`JJ_SERVER_ALLOW_UNAUTHENTICATED`) is set, while health probes stay open. Kubernetes TokenReview caches results by token digest in a 1,024-entry, 30-second positive LRU cache and a 4,096-entry, 5-second negative cache for invalid credentials. Verified OIDC and TokenReview RPCs emit `x-jj-server-caller-key` and `x-jj-server-caller-ttl-secs` (`<= 30s`).
* **Per-project ServiceAccount allowlist:** Optional `--project-sa-allowlist` (`JJ_SERVER_PROJECT_SA_ALLOWLIST`) restricts `K8sServiceAccount` callers to configured project IDs (or `*` for platform accounts), enforced uniformly through `AuthorizedStore` across all gRPC services.
* **Read-only worker gate:** `worker-for-actor` credentials allow only read-only RPCs (`Read*`, `Get*`, `List*`, `Resolve*`, `CheckWorkingCopyChanges`, and `Workspaces` `Query`, `Checkout`, `ReadTree`, `ReadBlob`) and fail closed on mutating or unknown methods.
* **Authorized store boundary:** Handlers reach `CompositeStore` only through `AuthorizedStoreFactory` and `AuthorizedStore` (`ReadAccess` / `WriteAccess`), keeping raw handles private.
* **Interim actor repo-suffix guard:** Optional `--auth-enforce-actor-repo-suffix` (`<alnum>_<namespace>_<actorName>`, requiring an explicit `repo_id` on actor repo registration) restricts OIDC actor writes on repository registration and deletion, operation-store mutations, and workspace mutations. Project-scoped object writes are not actor-suffix scoped.
* **Provenance, ProjectBlobs, and path fields:** Commit writes strip client `actor-sub` and `actor-uid` keys and stamp verified first-writer claims outside Git SHA-1 hashing. Storage isolates immutable object tables by project ID and enforces ProjectBlobs ownership isolation (Project and Repository ACL tables remain planned). Tree RPCs and `ReadFileRequest`, `WriteFileRequest`, `WriteFileChunk`, `ReadSymlinkRequest`, `WriteSymlinkRequest`, `ReadTreeRequest`, and `ReadBlobRequest` carry an optional canonical `path` field.
* **Server and daemon caches:** Cross-request server caches default to off (`--blob-cache-mb=0`, `--server-project-cache-entries=0`, `--workspaces-repo-cache-entries=0`), with opt-in single-tenant blob caching gated behind ProjectBlobs ownership and opt-in `Workspaces` single-head `ReadonlyRepo` caching gated behind auth, `get_op_heads_for_project`, full caller-identity partitioning, and per-request `OpWalkBudget` scoping. The workstation daemon partitions lookups, auth markers, and singleflight coalescing by `(upstream_url, namespace_id, caller_isolation_key)`. OIDC and TokenReview callers use `x-jj-server-caller-key` (cached in RAM for `<= 30s`, evicted on `UNAUTHENTICATED`). Static tokens and older servers fall back to `caller_auth_fingerprint` (SHA-256 of the normalized Authorization header, never unverified local JWT claims).

**Planned evolution (not yet implemented or validated):**

* **Authoritative non-versioned ACL tables:** Project and Repository ACL tables keyed on opaque repository IDs (superseding interim actor repo-suffix scoping per [Hierarchy](hierarchy.md#keys-and-namespaces)) for content, copy/clone, and auxiliary metadata RPCs. Targets include compiled local policy snapshots, bounded group-cache TTLs, asynchronous deduplicated audits, active session invalidation, and read ACLs on mutable repository state.
* **Delegation and governance:** Dual-identity proxy checks, controlling-human links, server-side commit author validation, boundary-checked path-restricted write identities, immutable-revision agent tokens, deterministic approval gates, and decoupled typed review tables.
* **Path restrictions and shared caching:** Canonical `path` auth markers in both L1 and L2 or full local-cache disablement for path-restricted tenants, `(ProjectId, BlobId/SymlinkId, FilePath)` bindings, logical-to-physical blob obliteration, unproven Merkle-opaque trees, and any shared cross-request server read cache behind auth, ownership, and audit checks.

## Non-Negotiable Invariants

* **DO** isolate immutable objects per Project, placing codebases needing hidden commit text, authors, or graph topology in separate Projects.
* **DO** fail closed on unauthenticated non-loopback binds unless `--allow-unauthenticated` is set, keeping unauthenticated health probes (and future metrics endpoints) free of tenant metadata.
* **DO** keep server caches per request by default. Any optional shared read cache must run authorization, ownership, and audit checks ahead of every hit and never cross-serve tenants or principals.
* **DO** (`main`) preserve `path` on tree RPCs, and verify workspace-to-repository binding before reading or mutating state on any RPC taking both a repository ID and a workspace ID.
* **DO** (Milestone 1+) route handler storage access through an authorized store boundary with no direct access to raw database or object-store handles.
* **DO** (Milestone 1+) fail closed on unknown or mutating RPCs for `worker-for-actor` credentials.
* **DO** (Milestone 1+) strip client `actor-sub` and `actor-uid` keys on commit writes and stamp verified first-writer claims outside Git hashes.
* **DO** (Milestone 1+) enforce ProjectBlobs ownership over deduplicated BlobStore bytes and preserve optional `path` fields on file and symlink RPCs.
* **DO** (Milestone 1+) partition local daemon caches and singleflight coalescing by verified caller isolation key.
* **DO** (Planned) store Repository ACLs in non-versioned tables keyed on opaque repository IDs outside jj's operation log so `jj undo` and `jj op restore` cannot revert revocations.
* **DO** (Planned) authorize source reads on upload deduplication, copy, clone, and transplant RPCs, and route auxiliary metadata RPCs through content-read authorization middleware.
* **DO** (Planned) normalize canonical paths before every path ACL, binding, or prefix check, and include canonical `path` in both L1 and L2 local cache auth markers (or disable local caching altogether) for path-restricted tenants.
* **DO** (Planned) enforce dual-identity proxy scope intersection, pin short-lived agent tokens to immutable revisions, evaluate policy and approval gates in deterministic server code, and store code reviews in separate typed tables pointing stable Review IDs at immutable Commit IDs.
* **DO NOT** cache permission-denied results in any object cache, or mix quota negative caches with authorization.
* **DO NOT** store raw bearer tokens on disk, trust unverified local JWT claims, or place any digest-keyed read cache ahead of authorization, audit, or ownership checks.
* **DO NOT** store ACLs or revocations in jj views, operation logs, or snapshotted trees, or treat bare digests as cross-Project or cross-path capabilities.
* **DO NOT** (Milestone 1+) trust client `actor-sub` or `actor-uid` claims.
* **DO NOT** (Planned) trust proxy transport identity without end-user scope intersection, issue floating-head agent tokens, use LLM prompts as policy or approval gates, or store code-review state in untyped VCS tag bags.
