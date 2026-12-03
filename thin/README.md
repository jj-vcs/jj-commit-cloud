# jj-server-thin

jj-server-thin is a small, standalone client for the `jj_server.v1.Workspaces` action API exposed by [jj-server](../server/). It is built for headless services, CI runners, and coding-agent containers that want to open a workspace, upload file edits, commit, query history, and materialize trees without linking `jj_lib` locally or running a background watcher daemon.

jj-server-thin is a separate binary from the full [jj CLI](../cli/). It does not impersonate jj, does not mirror jj's full command surface, and stores its local stat cache in `.jj-server-thin/state.json` rather than `.jj/`. Full interactive VCS work stays in the [jj CLI](../cli/), which links `jj_lib` directly.

<!--
Diagram styling and update instructions:
- Mermaid flowchart LR with rounded nodes, curvy basis arrows, rounded subgraph, and Light/Dark-adaptive translucent fills (no theme override): subtle blue (#4C7BD90F / #4C7BD9) for jj-server-thin, medium blue (#4C7BD924 / #4C7BD9) for local workspace state, solid indigo (#4051B5 / #6C7EE1, white text) for jj-server, airy tinted blue panel (#4C7BD908 / #4C7BD955) for the sandbox subgraph, and #4C7BD9 arrows. No green, yellow, or red.
- To update: edit the node or edge declarations below and preview the rendered Mermaid block in Markdown.
-->
```mermaid
%%{init: {"themeVariables": {"fontSize": "12px"}, "flowchart": {"curve": "basis", "nodeSpacing": 20, "rankSpacing": 36, "padding": 10, "subGraphTitleMargin": {"top": 6, "bottom": 12}}}}%%
flowchart LR
    classDef client fill:#4C7BD90F,stroke:#4C7BD9,stroke-width:1.5px,rx:10,ry:10;
    classDef server fill:#4051B5,stroke:#6C7EE1,stroke-width:1.5px,color:#FFFFFF,rx:10,ry:10;
    classDef store fill:#4C7BD924,stroke:#4C7BD9,stroke-width:1.5px,rx:10,ry:10;

    subgraph Agent["Agent Sandbox or Headless Service"]
        State("Workspace files +<br/>.jj-server-thin/state.json"):::store
        Thin("jj-server-thin"):::client
        State --- Thin
    end

    Server("jj-server<br/>Workspaces + BackendService"):::server
    Thin -->|"1-RPC stateless inline_changes<br/>(large files > 1 MiB via BackendService)"| Server

    style Agent fill:#4C7BD908,stroke:#4C7BD955,stroke-width:1.5px,rx:12,ry:12
    linkStyle default stroke:#4C7BD9,stroke-width:1.5px
```

## Change Tracking and Round Trips

Each mutating or querying command scans the workspace against `.jj-server-thin/state.json` using `lstat` fingerprints (`kind`, `len`, `mtime`, `ino`, `dev`) and a racy-mtime SHA-256 check (50 ms on sub-second filesystems, 1 s when `mtime_nsec == 0`) for rapid same-size overwrites. Reserved directories (`.jj-server-thin`, `.jj`, `.git`) are skipped on scan and rejected on materialization.

Dirty files up to 1 MiB ship inline inside `RunActionsRequest.inline_changes` or `QueryRequest.inline_changes` (capped at 60 MiB total by default below the server's 64 MiB default gRPC limit, and 10,000 entries per request), so a commit or query finishes in a single stateless RPC with no background watcher daemon and no server-side replica affinity. Files larger than 1 MiB are uploaded beforehand through `jj_server.backend.BackendService.WriteFile` (up to 4 MiB) or `WriteFileStream` (above 4 MiB) and referenced by `ChangeEntry.file_id`.

The `WriteChanges` RPC and `min_seq` fields on `jj_server.v1.Workspaces` exist only for wire compatibility with the demo thin client. jj-server-thin does not use them, and we plan to remove the sequence-number mechanism once demo callers move to the stateless inline path.

## Commands

| Command | Wire RPC(s) | Purpose |
| :--- | :--- | :--- |
| `jj-server-thin open --server <URL> --project <P> --repo <R> [--base <REV>] [--force] [DIR]` | `OpenWorkspace`, `Checkout` | Open or reopen a server-held workspace and materialize its base tree (`--force` overwrites dirty edits when remote `@` moved) |
| `jj-server-thin sync` | `RunActions(inline_changes, actions=[])` | Snapshot dirty local changes durably into `@` without creating a new commit |
| `jj-server-thin commit -m <MSG> [PATHS...]` | `RunActions(inline_changes, Commit)` | Snapshot dirty files, finalize `@`, and print the 40-char commit ID |
| `jj-server-thin describe -m <MSG> [-r <REV>]` | `RunActions(inline_changes, Describe)` | Update a commit's description |
| `jj-server-thin new [PARENTS...] [-m <MSG>] [--no-edit]` | `RunActions(inline_changes, New)` | Create a new empty commit and materialize tree changes |
| `jj-server-thin status` | `Query(inline_changes, "status")` | Show workspace status |
| `jj-server-thin diff [-r <REV>] [--name-only\|--summary\|--stat]` | `Query(inline_changes, "diff")` | Show changed paths, summary, diffstat, or unified patch |
| `jj-server-thin log [-r <REVSET>] [-n <N>] [--no-graph] [-T <TMPL>]` | `Query(inline_changes, "log")` | Query commit history |
| `jj-server-thin query <CMD> [ARGS...]` | `Query(inline_changes, <CMD>)` | Run bounded read queries (`revset`, `show`, `op-log`, `evolog`, `resolve`) |
| `jj-server-thin checkout <TARGET> [--read-only]` | `RunActions(Edit)` (or read-only `Checkout` with `--read-only`) | Switch `@` to `<TARGET>` and materialize its tree, or enter detached read-only mode without moving `@` |
| `jj-server-thin rebase -s/-r <REV> -d <DEST>` | `RunActions(inline_changes, Rebase)` | Rebase commits and materialize working-copy changes |
| `jj-server-thin merge <P1> <P2>... [-m <MSG>] [--bookmark <B>]` | `RunActions(inline_changes, Merge)` | Create a multi-parent merge commit and materialize working-copy changes |
| `jj-server-thin close` | `CloseWorkspace` | Close the workspace on the server and remove `.jj-server-thin/state.json` |

With `checkout --read-only <TARGET>`, the workspace enters detached read-only mode: read queries continue to work without snapshotting detached files onto `@`, mutating commands are blocked, and `checkout <REV>` or `open` reattaches to `@`.

Global flags:

* `-R, --workspace <DIR>`: Target workspace root (defaults to searching upward from the current directory).
* `--json`: Emit structured JSON on stdout.
* `--token-file <PATH>`: Read a Bearer, OIDC, or Kubernetes `TokenReview` token from a file.
* `--max-message-bytes <BYTES>`: Maximum gRPC message size (`JJ_SERVER_MAX_MESSAGE_BYTES`, default 256 MiB).

## Authentication and Local State

jj-server-thin resolves Bearer tokens in this order: `--token-file`, `JJ_SERVER_CLIENT_AUTH_TOKEN_FILE`, `JJ_SERVER_CLIENT_AUTH_TOKEN`. Optional commit-scoped read tokens are read from `JJ_SERVER_COMMIT_TOKEN` and sent in `x-jj-server-commit-token`. Credentials live only in process memory on sensitive gRPC metadata headers and are never written to `.jj-server-thin/state.json`.

On Unix, `.jj-server-thin` is created with `0700` permissions (rejecting symlinks) and `state.json` is written via atomic write-then-rename with `0600` permissions.

## Quick Example

```bash
cargo build --release -p jj-server-thin
jj-server-thin open --server http://127.0.0.1:8080 --project demo --repo demo-agent-1 /tmp/ws
cd /tmp/ws
echo "hello" > notes.txt
jj-server-thin diff --name-only
jj-server-thin commit -m "add notes" --json
jj-server-thin log -r @- --no-graph -T commit_id
jj-server-thin close
```
