# Multi-Head Operation Logs and Server Reconciliation

## Summary

Writers never block each other when publishing an operation. Each repository stores a set of active operation heads, usually just one. Publishing removes the new operation's parents and adds the new operation in one atomic transaction, so concurrent writers both succeed and leave sibling heads. A separate stateless RPC, `ReconcileOpHeads`, merges those heads later (or returns immediately on a single-head fast path), while `GetOpHeads` stays read-only.

* Retrying a publish is safe because operations are content-addressed and head updates use atomic set semantics.
* `ReconcileOpHeads` merges jj views in-process under project-pinned exact-head compare-and-swap (CAS) and retries only expected-heads races. It honors a per-repository kill switch and returns `client_resolution_required = true` when cross-branch rewrites need client rebasing.
* The server persists objects and operations before updating any head or workspace pointer, and keeps head and pre-write checks strong.
* Passive tools stay read-only with `--ignore-working-copy --at-op=<op_id>` (an explicit operation ID with no `+` suffix) or `GetOpHeads`, never `--ignore-working-copy` alone or `--at-op=@`.
* Concurrent agents each get their own lightweight repository inside a shared Project ([Hierarchy](hierarchy.md)).

This rejects single-head reject-only CAS, which stalls async write queues and triggers retry storms, and unmanaged client-side reconciliation, which causes infinite merge loops.

## Context and Constraints

A server-backed jj repository can have several writers at once: a developer switching between CLI and browser IDE, parallel terminals, a daemon flushing writes over a WAN, or a human pairing with a coding assistant. Allowing multiple operation heads without server-side convergence causes four failures:

* **Client merge loops:** Two clients read divergent heads [*O*<sub>1</sub>, *O*<sub>2</sub>], compute distinct merged operations *O*<sub>3</sub> and *O*<sub>4</sub> with different timestamps, and both publish additively. Because each write preserves unknown siblings, storage advances to [*O*<sub>3</sub>, *O*<sub>4</sub>], then [*O*<sub>5</sub>, *O*<sub>6</sub>], forever.
* **Criss-cross bugs and slow walks:** Picking one closest common ancestor on a criss-cross graph corrupts view merges and working-copy resolution. Recursive merging fixes the result but can overflow constrained worker stacks on deep graphs, and walks that revisit nodes on forked-and-merged graphs can hang for minutes.
* **Quota-burning write loops:** Read paths that discard in-memory merges and workspace updates that skip exact-head CAS checks drive conflicting writes until user quotas run out.
* **Avoidable sibling operations:** Shell prompts, file watchers, and language servers cause divergence if they snapshot or reconcile on refresh. Dual client-and-server writers for one action, missing local workspace locks, and frequent uncoordinated VFS snapshots do the same.

## Decision

### Additive Operation Publishing

Rejecting stale heads stalls concurrent devices and buffered daemons into retry bursts. Every metadata backend therefore stores a per-repository set of active operation IDs (`OpHeads`), holding one entry when uncontended. Publishing *O*<sub>new</sub> with parent heads *P* through `UpdateOpHeads` or single-roundtrip `PublishOperation` in the operation-store service runs one atomic read-modify-write: read active heads, remove *P*, add *O*<sub>new</sub>, and commit. Any sibling head *O*<sub>other</sub> not in *P* stays intact, so neither RPC returns `ABORTED` on head contention.

Each engine implements that atomic update using its native concurrency model ([Portability and Scale](portability-and-scale.md)):

* **Cloud Spanner:** `OpHeads` array column on `Repositories` in serializable read-write transactions.
* **PostgreSQL 17:** Normalized `op_heads` child table cascading from `repositories`, under `READ COMMITTED` with narrow `FOR NO KEY UPDATE` parent-row locks and jittered retries on `40001` and `40P01`.
* **SQLite:** JSON column inside `BEGIN IMMEDIATE` transactions.
* **In-memory:** Per-repository list guarded by a mutex.

No store may split head reads from writes across separate transactions, including in-memory tests.

Retrying a publish is idempotent for two reasons. Every semantic field of an operation and every other immutable object enters its content hash before it is populated and persisted, and `OpHeads` updates use atomic set semantics so replays before supersession are no-ops. If a publish commits, the reply drops, and a later operation supersedes *O*<sub>new</sub>, a late replay can resurrect *O*<sub>new</sub> as a phantom sibling head. To guard against late replays after supersession, every Milestone 1 backend records a publication marker (`Operations.Published` on Cloud Spanner, `NOT NULL` `operations.published` on PostgreSQL and SQLite, and an in-memory flag on `MemoryMetadataStore`) atomically inside `UpdateOpHeads`, `PublishOperation`, and reconciliation transactions, and skips re-adding heads that are already marked published. Keeping `WriteOperation` insert-only prevents retries from clearing that marker.

### Read RPCs and Server Reconciliation

Merging heads inside a read RPC couples read availability to write permissions, crashes cancelled reads, and amplifies merge bugs across readers. `GetOpHeads` stays read-only. Convergence runs in `ReconcileOpHeads` inside the server reconciliation engine, using native Rust jj view merging over in-process storage adapters.

<!--
Diagram styling and update instructions:
- Compact Mermaid sequenceDiagram styled with the Light/Dark-safe jj base theme: solid indigo actor cards (#4051B5 / #6C7EE1, white text), deep navy note cards (#223052 / #4C7BD9, #EDF2FA text) that mask lifelines, and #4C7BD9 lifelines, arrows, and message text that read on light and dark pages.
- Keep participant labels and messages concise with <br/> breaks so the diagram fits standard page width. Never use semicolons inside Note lines.
- To update: edit participants or arrows if OpStoreService RPC names or CAS retry behavior change.
-->
```mermaid
%%{init: {"theme": "base", "themeVariables": {"fontSize": "12px", "primaryColor": "#223052", "primaryBorderColor": "#4C7BD9", "primaryTextColor": "#EDF2FA", "lineColor": "#4C7BD9", "actorBkg": "#4051B5", "actorBorder": "#6C7EE1", "actorTextColor": "#FFFFFF", "actorLineColor": "#4C7BD9", "signalColor": "#4C7BD9", "signalTextColor": "#4C7BD9", "labelBoxBkgColor": "#223052", "labelBoxBorderColor": "#4C7BD9", "labelTextColor": "#EDF2FA", "loopTextColor": "#4C7BD9", "noteBkgColor": "#223052", "noteBorderColor": "#4C7BD9", "noteTextColor": "#EDF2FA", "activationBkgColor": "#223052", "activationBorderColor": "#4C7BD9", "sequenceNumberColor": "#FFFFFF"}, "sequence": {"actorMargin": 16, "width": 120, "height": 42, "boxMargin": 14, "boxTextMargin": 8, "messageMargin": 34, "diagramMarginX": 8, "diagramMarginY": 8}}}%%
sequenceDiagram
    autonumber
    participant A as Client A
    participant B as Client B
    participant S as jj-server<br/>(Stateless Replicas)
    participant DB as MetadataStore<br/>(OpHeads)

    Note over A,DB: Additive writes preserve sibling heads
    A->>S: UpdateOpHeads<br/>([O0] -> O1)
    B->>S: UpdateOpHeads<br/>([O0] -> O2)
    S->>DB: Atomic repo txns:<br/>OpHeads = [O1, O2]

    Note over A,DB: Read RPC stays pure
    A->>S: GetOpHeads(repo)
    S-->>A: [O1, O2] (no mutation)

    Note over A,DB: Replicas converge via exact-head CAS
    A->>S: ReconcileOpHeads(repo)
    B->>S: ReconcileOpHeads(repo)
    S->>DB: Req A & B read [O1, O2],<br/>merge views in-process
    S->>DB: Req A: CAS [O1, O2] -> [O3]<br/>(succeeds)
    S-->>A: Single head [O3]
    S->>DB: Req B: CAS [O1, O2] -> [O4]<br/>(ABORTED: mismatch)
    S->>DB: Req B retries: reads [O3]<br/>(length-1 fast path)
    S-->>B: Single head [O3]
```

Single-head repositories return immediately from `ReconcileOpHeads` without a per-repository mutex, merge code, or write transaction. Read-only callers use `GetOpHeads` directly. Planned ACL work will let length-1 `ReconcileOpHeads` require only read permission and check write permission only when merging.

Head reads (`GetOpHeads`, `ReconcileOpHeads`) and pre-write existence checks must be strong reads so lagging replicas never miss recent heads or dependencies and cause phantom forks or stale-workspace errors. Bounded stale reads apply only to paginated metadata listings and to immutable objects whose `NOT_FOUND` responses fall back to a strong read.

Multi-head merges run full jj view and operation merges in-process, never timestamp tie-breaking. Merges run iteratively with single-visit ancestor walks that stop early at bounded caps. Planned ancestor pointers on operation rows will bound those walks further.

To commit a merge across stateless replicas, the handler reads the repository's project ID and active heads together and computes *O*<sub>3</sub>. It then CAS-swaps the exact head snapshot ([*O*<sub>1</sub>, *O*<sub>2</sub>] to [*O*<sub>3</sub>]) pinned to that project ID, blocking cross-project delete-and-reregister races with `FAILED_PRECONDITION`. CAS mismatches return `ABORTED`. The handler retries only that expected-heads race with jittered exponential backoff up to a small cap while honoring the RPC deadline. Non-race `ABORTED`, `DEADLINE_EXCEEDED`, `RESOURCE_EXHAUSTED`, and caller cancellation fail immediately.

`ReconcileOpHeads` never materializes files. The workspace service updates checkouts separately using expected-operation CAS so racing tabs converge. Cross-branch commit rewrites, abandonments, missing predecessor metadata, or walk-cap hits fail closed by returning `client_resolution_required = true` and active heads for local rebasing.

A per-repository kill switch stops thrashing repositories. Bypass mode returns `client_resolution_required = true` with active heads for CLI recovery. Quarantine mode returns non-retryable `FAILED_PRECONDITION` to stop automated merge storms without triggering client fallback. Clients fall back to local resolution on `UNIMPLEMENTED` (older servers), `PERMISSION_DENIED` (read-only callers), `client_resolution_required = true`, or expected-heads `ABORTED` when server CAS retries exhaust (Milestone 1's `JjServerOpHeadsStore` currently matches any `ABORTED` status code). Bounded local fallback preserves availability during rare CAS exhaustion, while quarantine `FAILED_PRECONDITION` halts runaway merge fan-out.

Load-balanced replicas keep transactions short and stateless, without sticky per-user affinity, bare boolean lock flags without lease timestamps, or global sequential visibility queues. Clients and servers classify errors into three groups:

* **Retryable:** Expected-heads `ABORTED`, `UNAVAILABLE`, and bounded `NOT_FOUND` waits when checkout metadata outpaces operation persistence.
* **Permanent:** `FAILED_PRECONDITION`, `RESOURCE_EXHAUSTED`, `DATA_LOSS`, `INVALID_ARGUMENT`, `PERMISSION_DENIED`, `UNAUTHENTICATED`, and non-race `ABORTED` (short-TTL quota negative caching is planned for Milestone 2+).
* **Deadlines:** `DEADLINE_EXCEEDED` fails immediately when the caller deadline expires or inside `ReconcileOpHeads`. Durable server queues remap terminal `DEADLINE_EXCEEDED` outcomes to a non-retryable code ([Process Boundaries](process-boundaries.md)).

A local daemon between CLI and server marks already-retried upstream errors so the CLI retries only local connection drops and retry loops never multiply.

### Write Ordering and Client Hygiene

To prevent phantom operation IDs, the server storage coordinator persists every immutable object and the `Operation` row before `OpHeads` or workspace pointers reference them:

```text
Blob / Symlink -> Tree -> Commit -> View -> Operation -> { Workspace checkout pointers, OpHeads }
```

In CLI commits, upstream jj advances `OpHeads` before the client wrapper syncs remote workspace metadata. Holding the local working-copy lock through snapshot publication and serializing post-commit sync under a local sync lock keeps remote workspace pointers monotonic, while the workspace service rejects references to unpersisted operations, views, commits, or trees. `BatchWrite` preserves this exact bottom-up order inside one synchronous RPC: it validates all inputs, repo-to-project bindings, and quarantine state upfront, persists files and symlinks, writes trees leaf-first and commits parent-first, and runs `PublishOperation` last so a mid-batch failure never exposes an operation pointing at missing objects. For Milestone 2+ server-authored workflows, the unproven target writes workspace pointers after `Operation` and before `OpHeads` so readers see updated checkout metadata immediately.

In Milestone 1, the local daemon proxies writes synchronously. When Milestone 2 adds an async write outbox, the daemon enforces a per-repository flush barrier before remote actions or `ReconcileOpHeads`, draining pending writes without blocking unrelated repositories and off shared read-cache locks.

Clients and tools follow four rules to avoid creating sibling heads:

* **Hold local workspace locks:** Keep the local working-copy lock through snapshot publication, and avoid frequent lock-free background VFS snapshots that depend on continuous reconciliation.
* **Assign one transaction owner:** Give each logical mutation one transaction owner per caller rather than overlapping CLI and server transactions. When the server owns a CLI-started mutation, the client refreshes heads before the next command to preserve read-your-writes.
* **Keep passive observers read-only:** Shell prompts, file watchers, and language servers must never snapshot or reconcile on refresh. Passing `--ignore-working-copy` alone stops working-copy snapshots, not operation-head resolution (which still merges divergent local heads and calls `ReconcileOpHeads` on server-backed repos). Passing `--at-op=@` still snapshots `@` unless paired with `--ignore-working-copy`, and still calls `ReconcileOpHeads` via `JjServerOpHeadsStore::get_op_heads`. Side-effect-free inspection requires `--ignore-working-copy --at-op=<op_id>` (an explicit operation ID with no `+` suffix) or calling `GetOpHeads` directly.
* **Recover stale workspaces by context:** Retry brief propagation races before reporting staleness. Auto-update only in serialized browser IDEs that track evolved commits in a client-side action queue, and keep `jj workspace update-stale` manual on live filesystems and for concurrent agents.

### Semantic Limits and External Reviews

Merging operation logs converges views, not semantic commit conflicts or external review state. Parallel rebases onto different parents or concurrent amends of a shared ancestor still produce divergent commits and break `jj undo` and `jj op restore` isolation across actors.

External review bridges enforce three rules. First, they run separate three-way merges for file trees and commit descriptions against the last published review base rather than overwriting web edits via last-writer-wins. Across upstream rebases, they reconcile deltas with fail-closed three-way merges rather than fail-open line-range overlap heuristics.

Second, publishing a commit binds a stable review ID to an immutable, garbage-collection-pinned commit ID in one atomic metadata pointer, keeping private drafts separate without export races. On the jj side, the client tracks the review with a local bookmark and a remote-tracking bookmark rather than a commit-description trailer, which mutates the commit ID on first upload and propagates across `jj split`, `jj duplicate`, and cherry-picks. All external review RPCs run outside read-write database transactions.

Third, concurrent cross-service review and status append logs order entries by database commit timestamps or monotonic server log positions, never by caller wall clocks.

### Multi-Agent Scaling Boundary

Heavy concurrent writers on one repository serialize on its `OpHeads` row and grow criss-cross merges under overlap (about 1 to 1.5 commits per second in this project's SQLite sandbox prototype benchmark). Share one repository only across one developer's clients or low-concurrency sequential and disjoint-branch handoffs. Give every concurrent mutating agent (from two agents up to thousands) its own lightweight repository inside a shared Project ([Hierarchy](hierarchy.md)) for private `jj undo` history, semantic safety, the length-1 `OpHeads` fast path, and zero-copy object sharing. Upstream jj independent per-workspace operation logs complement this model long term.

## Considered Options and Trade-Offs

Single-head CAS with client retry fits isolated synchronous single-workspace logs with rare races, keeping storage scalar and server code minimal. Outside that case, async write queues stall because daemons lack high-level commands to replay. Overlapping IDEs, CLIs, and assistants fall into retry storms, and multi-device flushes reject benign concurrent writes. Bounded local fast-forward retry hybrids still stall async queues and depend on unimplemented upstream per-workspace operation logs.

Additive multi-head storage costs no more for isolated agent repositories. An uncontended `OpHeads` set holds one entry, matching scalar cost and hitting the length-1 fast path while staying wire-compatible with async daemons, browser IDEs, and multi-device workflows.

| Dimension | Single-Head CAS + Client Retry (Rejected) | Unmanaged Multi-Head + Client Merge (Rejected) | Additive Multi-Head + Server Reconciliation (Chosen) |
| :--- | :--- | :--- | :--- |
| Best envelope | Isolated synchronous single-workspace logs | Single-host filesystems with OS locks | Isolated agent repos (length-1 fast path) and shared human, IDE, and daemon workflows |
| Head state | Scalar operation ID | Active operation ID collection | Active operation ID collection (length 1 uncontended) |
| Async daemons | Stalls, rejected writes cannot replay | Writes succeed, reads thrash | Buffered writes publish as siblings and converge once |
| Contention | Serialized retries and burst failures | Infinite loops ([*O*<sub>3</sub>, *O*<sub>4</sub>] to [*O*<sub>5</sub>, *O*<sub>6</sub>]) | Lock-free writes, single server CAS merge |
| Server logic | Minimal (scalar check) | Minimal (append-and-replace) | Moderate (in-process jj merges with CAS) |

Concrete reconciliation walkthrough:

1. Client A and Client B read [*O*<sub>0</sub>] and edit disjoint bookmarks concurrently.
2. Client A publishes *O*<sub>1</sub> ([*O*<sub>0</sub>] to *O*<sub>1</sub>), setting `OpHeads` to [*O*<sub>1</sub>].
3. Client B publishes *O*<sub>2</sub> ([*O*<sub>0</sub>] to *O*<sub>2</sub>). The atomic transaction retains *O*<sub>1</sub> and commits [*O*<sub>1</sub>, *O*<sub>2</sub>].
4. Both call `ReconcileOpHeads` on stateless replicas, which read [*O*<sub>1</sub>, *O*<sub>2</sub>], confirm no rebasing is needed, and compute merged views *O*<sub>3</sub> and *O*<sub>4</sub>.
5. Client A's replica wins exact-head CAS ([*O*<sub>1</sub>, *O*<sub>2</sub>] to [*O*<sub>3</sub>]) and returns [*O*<sub>3</sub>].
6. Client B's replica gets `ABORTED`, backs off, re-reads [*O*<sub>3</sub>] via the length-1 fast path, and returns [*O*<sub>3</sub>].
7. Retrying Client A's `UpdateOpHeads` before supersession is a no-op under set semantics. After supersession, every backend records `Operations.Published` (`operations.published` on PostgreSQL and SQLite, or an in-memory flag on `MemoryMetadataStore`) in the publish transaction and uses it to reject late replays.

## Current Implementation vs. Planned Evolution

On `main` today (Milestone 1):

* **Additive writes and hashing:** All four backends implement atomic additive `OpHeads` updates ([Portability and Scale](portability-and-scale.md)), atomic `PublishOperation`, project-pinned exact-head CAS, and sorted operation hashing (`commit_predecessors_set` and sorted `commit_predecessors`). Every backend also records `Operations.Published` / `NOT NULL` `operations.published` (or an in-memory flag on `MemoryMetadataStore`) atomically in the publish transaction with insert-only `WriteOperation` to reject late replays after supersession.
* **Stateless `ReconcileOpHeads`:** `GetOpHeads` stays pure for read-only credentials. `ReconcileOpHeads` keeps the length-1 fast path (skipping the per-repo coalescing mutex, merge, and write transactions after upfront write-level auth) and includes a per-repo coalescing mutex, project-pinned CAS, six-attempt jittered backoff, error classification, bypass/quarantine kill switch, deadline propagation, and `client_resolution_required = true` handoff. Walk caps are 10,000 operations, 4,096 commits per walk, 65,536 total commit visits, and 32 divergent heads.
* **Client fallback:** `JjServerOpHeadsStore::get_op_heads_with_reconciliation` falls back to `GetOpHeads` on `ABORTED`, `UNIMPLEMENTED`, or `PERMISSION_DENIED` (for read-only callers), uses returned `current_op_head_ids` on `client_resolution_required = true` (calling `GetOpHeads` only if empty), and fails without fallback on `FAILED_PRECONDITION` (quarantine). Narrowing client fallback to expected-heads `ABORTED` (or surfacing exhausted server CAS as an error rather than running concurrent local merges) is a future tightening.
* **Ordering, workspace CAS, and agent isolation:** The storage coordinator checks dependencies before publish, the workspace service enforces expected-operation CAS, the client wrapper holds local working-copy and sync locks, and the local daemon proxies writes synchronously. Per-agent repositories (`jj server init --server <url> --create --project-id <project>` with `jj-server.sync-project-commits = false`) isolate agent swarms.

Planned evolution (Milestone 2+):

* **Server checks and caching:** Defer write-ACL checks on length-1 `ReconcileOpHeads` (or route read-only callers to `GetOpHeads`), verify iterative merges with bounded ancestor pointers on operation rows, and add short-TTL quota negative caching.
* **Async daemon and server actions:** Add a durable local write outbox with per-repository flush barriers off read-cache locks, daemon retry-suppression markers on already-retried upstream errors, and the unproven `Operation` to `Workspace` to `OpHeads` write order for server-authored workflows.
* **Change-stream push invalidations:** Stream `OpHeads` updates from database change streams into a short-TTL queue and pub/sub broker without inline event-log tables or hot sequence counters. Notifications carry only routing keys such as the repository ID (never commit or file metadata) and act as advisory cache hints only (never a correctness or read-your-writes dependency), refreshing via `GetOpHeads` and never triggering `ReconcileOpHeads`. Delivery uses multiplexed per-host pools, least-privilege auth, self-healing reconnects, telemetry, and UI fallback polling. Milestone 1 needs zero notification infrastructure.
* **Cache freshness and pagination:** Validate cache freshness by operation ID (never root tree ID alone), pin one snapshot timestamp across paginated listings, and restrict bounded stale reads to listings and immutable objects with strong-read fallback on `NOT_FOUND`.
* **Review bridges and IDE queues:** Independent tree and description three-way merges, fail-closed rebase merges, and atomic zero-copy review pointers tracked via local and remote-tracking bookmarks (external RPCs outside read-write transactions). Also database-timestamped append logs, browser-IDE action queues, and upstream per-workspace operation logs.

## Non-Negotiable Invariants

* **DO** (Milestone 1+) keep `UpdateOpHeads` and `PublishOperation` additive inside one atomic per-repository transaction ([Portability and Scale](portability-and-scale.md)), preserving sibling heads and never returning `ABORTED` on head contention.
* **DO** (Milestone 1+) include every semantic field of an operation and every other immutable object in its content hash before populating and persisting it, grounding retry idempotency in content addressing and atomic `OpHeads` set updates.
* **DO** keep `GetOpHeads` pure and run convergence only in `ReconcileOpHeads` with a length-1 fast path.
* **DO** (Milestone 1+) run `ReconcileOpHeads` with single-visit bounded walks, project-pinned exact-head CAS, bounded retries on expected-heads races only, a per-repository kill switch, and fail-closed `client_resolution_required = true` handoff.
* **DO** keep head reads (`GetOpHeads`, `ReconcileOpHeads`) and pre-write existence checks strong, allowing bounded stale reads only for paginated listings and immutable objects with strong-read fallback on `NOT_FOUND`.
* **DO** persist immutable objects, `View` rows, and `Operation` rows before `OpHeads` or workspace pointers reference them (enforced in Milestone 1+ by server dependency checks and local CLI working-copy and sync locks).
* **DO** keep passive observers read-only via `--ignore-working-copy --at-op=<op_id>` (explicit operation ID, no `+` suffix) or `GetOpHeads`, never `--ignore-working-copy` alone or `--at-op=@`.
* **DO** (Milestone 1+) retry only the expected-heads race in `ReconcileOpHeads`, failing immediately on non-race `ABORTED`, `DEADLINE_EXCEEDED`, `RESOURCE_EXHAUSTED`, and cancellation, and separate retryable errors (including bounded `NOT_FOUND` waits for propagation skew) from permanent rejections.
* **DO** (Milestone 2+) mark already-retried upstream errors in any retrying daemon so the CLI retries only local connection drops.
* **DO** (Milestone 2+) validate cache freshness by operation ID, pin one snapshot timestamp across paginated listings, treat push invalidations as routing-key-only advisory hints refreshed via `GetOpHeads`, and authenticate notification streams with least privilege over multiplexed self-healing pools.
* **DO** isolate concurrent multi-agent workloads (2+ actively mutating agents) into separate lightweight repositories within a shared Project ([Hierarchy](hierarchy.md)).
* **DO NOT** adopt single-head reject-only CAS, blanket `SERIALIZABLE` isolation on PostgreSQL 17, or unmanaged client-side reconciliation.
* **DO NOT** mutate state, materialize working copies, or reconcile heads inside `GetOpHeads`, any read-only path, or any push-invalidation listener.
* **DO NOT** (Milestone 2+) hold shared daemon read-cache locks during outbound write flushes or `ReconcileOpHeads` waits.
* **DO NOT** add sticky per-user server affinity, bare boolean lock flags without lease timestamps, inline per-update event-log tables, caller-clock ordering for cross-service logs, or dual client-and-server operation transactions for one action.
* **DO NOT** (Milestone 2+) overwrite external review descriptions via last-writer-wins uploads, use fail-open line-range overlap heuristics across rebases, store review IDs in commit-description trailers, or call external review services inside read-write database transactions.
