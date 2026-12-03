# Daemon Agent Instructions

Apply these crate-specific invariants alongside [AGENTS.md](../AGENTS.md) whenever editing `daemon/`. Keep changes aligned with [docs/decisions/process-boundaries.md](../docs/decisions/process-boundaries.md) and [docs/decisions/access-control.md](../docs/decisions/access-control.md).

## Authority and Write Semantics

* **Cache Proxy Only:** Keep jj-server-daemon as an optional per-user local proxy and read cache; repository authority, mutable head ordering, and reconciliation stay on stateless jj-server. Never run an authoritative local database inside the daemon, proxy CLI commands over a PTY or typed gRPC delegation fork, or build VCS control planes on VFS magic files.
* **Synchronous Writes & Retries:** Milestone 1: proxy mutating RPCs synchronously to the server and pass workspace RPCs through uncached (Milestone 1+ for uncached workspace RPCs). Milestone 2+ (once daemon retries are added): tag already-retried upstream errors with a retry-suppression marker so the CLI retries only local transport drops.
* **Async Work Log:** Milestone 2+: gate any asynchronous rolling work log on measured WAN latency. Require synchronous pre-enqueue write-permission checks, pre-append deduplication, count-and-byte batch caps, chunked large-file bypass (no whole-file RAM buffering), detached flush deadlines with foreground cancellation propagation, per-repository flush barriers off read-cache locks, and fail-closed containment so no later operation references an unpersisted object (per-repository quarantine is unproven).

## Transport, Permissions, and Cache Isolation

* **Unprivileged Per-User Transport:** Never store raw bearer tokens on disk or trust unverified local JWT claims. Milestone 1+: listen on a `0600` Unix domain socket inside a `0700` state directory on Linux/macOS (or secret-authenticated loopback TCP on Windows), reject symlinked state directories, and verify peer UID and PID.
* **Two-Tier Cache Hygiene:** Milestone 1+: pair a byte-bounded L1 RAM LRU with an optional atomic write-then-rename L2 disk CAS (`0700` dirs, `0600` files; support RAM-only mode for restricted tenants; Planned: single-owner sharing with jj-vfs). Partition lookups, auth markers, and singleflight coalescing by upstream server, scope, and caller isolation key: use server-emitted verified `x-jj-server-caller-key` on OIDC/TokenReview RPCs, falling back to a SHA-256 auth-header fingerprint for static tokens or older servers. Cache only successful object responses: never cache permission-denied results (even for one principal), and keep quota negative caches separate from auth. Skip caching commits on write so reads cache the authoritative first-writer commit.
