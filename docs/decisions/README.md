# Design Decisions

## Summary

Core architectural choices in [JJ Server](../../README.md), the alternatives they reject, and the invariants every change must keep are organized by topic below. [System Design](../design.md), [Data Model](../data-model.md), and [Cloud Spanner and Cloud Storage Architecture](../spanner-and-gcs-design.md) explain how the system works. Consult the relevant topic before changing core boundaries.

## Decisions

| Document | Decision | Rejected Alternatives |
| :--- | :--- | :--- |
| [Storage](storage.md) | Typed relational `MetadataStore` and separate `BlobStore` under `CompositeStore` (Milestone 1+) | Opaque KV blob stores, interleaving `Operations` under `Repositories`, row-deletion TTLs on core history, Project-wide change-ID indexes, unbounded single-transaction tree writes |
| [Oplog Reconciliation](oplog-reconciliation.md) | Additive multi-head `OpHeads` writes (Milestone 1+) merged by stateless CAS server reconciliation | Reject-only single-head CAS, client merge loops, side-effecting `GetOpHeads`, concurrent agents sharing one Repository |
| [Process Boundaries](process-boundaries.md) | Stateless Rust server over `jj_lib`, direct CLI, local caching daemon, and high-level `Workspaces` actions | PTY command proxies, typed gRPC CLI forks, authoritative daemon DBs, VFS magic files, cross-RPC request state and sequence numbers |
| [Hierarchy](hierarchy.md) | Separate Project, Repository, and Workspace tiers with opaque IDs and one Repository per agent | Collapsing Repository into Workspace, usernames or counters in primary keys, eager *O*(*N*<sup>2</sup>) cross-repo indexing |
| [Portability and Scale](portability-and-scale.md) | All backends compiled in, native Spanner GoogleSQL, row-locked PostgreSQL 17 (Milestone 1+), gated chunking, mountless container workflows | Cargo feature-gating backends, PGAdapter over Spanner, unmeasured chunking, build or console services in core crates |
| [Access Control](access-control.md) | Per-Project object isolation, per-request server caches, path fields on RPCs, and planned external ACLs and deterministic gates | ACLs in the op log, caches before auth/audit, caching permission-denied results, floating-head tokens or LLM gates (planned) |

## When to Update a Decision

Routine bug fixes and refactors need no decision update. Update the owning topic page in place (do not add numbered ADR files) whenever a change alters one of these boundaries. Make the update in the same PR, or in an earlier maintainer-approved PR when reversing an invariant:

* Storage trait abstractions (`MetadataStore`, `BlobStore`, `CompositeStore`), primary key layouts, or Spanner interleaving topology.
* Operation-head concurrency semantics, write-before-publish ordering, or persistence contracts across `.proto` services.
* Process boundaries across the CLI, jj-server-daemon, jj-server, or virtual filesystem daemons.
* Access control boundaries, authentication token semantics, cache isolation rules, or backend compilation portability.

Follow [docs/AGENTS.md](../AGENTS.md) when adding a decision: open with `## Summary`, compare options in a short trade-off table, separate current behavior from planned work, and end with `## Non-Negotiable Invariants`. [AGENTS.md](../../AGENTS.md) and the [self-review skill](../../.agents/skills/self-review/SKILL.md) enforce each item according to its scope (`main`, Milestone 1+, or planned). Move planned items into active prose in the PR that ships them.
