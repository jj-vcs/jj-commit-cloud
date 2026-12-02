// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Command-line entry point for `jj-server-thin`, a thin client for the `jj_server.v1.Workspaces`
//! action API.
//!
//! # Authority and Crash-Safety Ordering
//! Every mutating or querying command scans the local workspace against
//! `.jj-server-thin/state.json`, submits dirty changes and the requested action or query to
//! `jj-server`, materializes any returned `working_copy_changes` onto disk, and only then
//! atomically updates `.jj-server-thin/state.json`.

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::ExitCode;

use anyhow::{Context, Result, bail};
use clap::{Args, Parser, Subcommand};
use jj_server_common::v1::{
    Action, CommitAction, DescribeAction, EditAction, MergeAction, NewAction, RebaseAction, action,
};
use jj_server_thin::auth::AuthInterceptor;
use jj_server_thin::rpc::{
    DEFAULT_MAX_GRPC_MESSAGE_BYTES, QueryParams, SnapshotBatchProgress, ThinClient,
    normalize_server_url, validate_query_params,
};
use jj_server_thin::state::{CachedFile, CachedKind, STATE_VERSION, WorkspaceState};
use jj_server_thin::sync::{
    materialize_changes, scan_files, scan_workspace, validate_server_change_entry,
    validate_server_changes,
};
use serde_json::json;

#[derive(Debug, Parser)]
#[command(
    name = "jj-server-thin",
    about = "Thin headless and coding-agent client for the jj_server.v1.Workspaces API"
)]
struct Cli {
    /// Workspace root directory (defaults to searching upward from the current directory).
    #[arg(short = 'R', long = "workspace", global = true)]
    workspace: Option<PathBuf>,

    /// Emit machine-readable JSON output on stdout.
    #[arg(long = "json", global = true, default_value_t = false)]
    json: bool,

    /// Path to a file containing a Bearer, OIDC, or TokenReview token.
    #[arg(long = "token-file", global = true)]
    token_file: Option<PathBuf>,

    /// Maximum gRPC message size in bytes (default 256 MiB).
    #[arg(
        long = "max-message-bytes",
        global = true,
        env = "JJ_SERVER_MAX_MESSAGE_BYTES",
        default_value_t = DEFAULT_MAX_GRPC_MESSAGE_BYTES
    )]
    max_message_bytes: usize,

    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Open or initialize a server-held workspace on a project and repository.
    Open(OpenArgs),
    /// Close the server-held workspace and remove local `.jj-server-thin` state.
    Close,
    /// Scan local file edits and snapshot dirty changes durably into `@`.
    Sync,
    /// Snapshot local changes and finalize `@` with a commit message.
    Commit(CommitArgs),
    /// Update the description of `@` or another revision.
    Describe(DescribeArgs),
    /// Create a new empty commit on parent revision(s).
    New(NewArgs),
    /// Show workspace status.
    Status,
    /// Show diff summary or patch for `@` or a revision.
    Diff(DiffArgs),
    /// Show commit log for the workspace.
    Log(LogArgs),
    /// Run a bounded read query (`revset`, `show`, `status`, `diff`, `log`, `op-log`, `evolog`, `resolve`).
    Query(QueryArgs),
    /// Switch `@` to `<target>` and materialize its tree (or read-only tree sync with `--read-only`).
    Checkout(CheckoutArgs),
    /// Rebase revisions onto new destinations.
    Rebase(RebaseArgs),
    /// Create a multi-parent merge commit and optionally update a bookmark.
    Merge(MergeArgs),
}

#[derive(Debug, Args)]
struct OpenArgs {
    /// JJ Server gRPC URL (e.g. `http://127.0.0.1:8080`).
    #[arg(long = "server", env = "JJ_SERVER_URL")]
    server: Option<String>,

    /// Project identifier.
    #[arg(long = "project", env = "JJ_SERVER_PROJECT")]
    project: Option<String>,

    /// Repository identifier within the project.
    #[arg(long = "repo", env = "JJ_SERVER_REPO")]
    repo: Option<String>,

    /// Workspace name within the repository.
    #[arg(long = "name", default_value = "default")]
    name: String,

    /// Optional base commit hex ID or revset for `@`.
    #[arg(long = "base", env = "JJ_SERVER_BASE")]
    base: Option<String>,

    /// Skip materializing the initial tree on disk.
    #[arg(long = "no-checkout", default_value_t = false)]
    no_checkout: bool,

    /// Overwrite uncommitted local edits when resyncing disk after remote `@` moved.
    #[arg(long = "force", default_value_t = false)]
    force: bool,

    /// Target workspace directory (defaults to `-R` or current directory).
    dir: Option<PathBuf>,
}

#[derive(Debug, Args)]
struct CommitArgs {
    /// Commit message.
    #[arg(short = 'm', long = "message")]
    message: String,

    /// Optional repository-relative paths to include in the commit.
    paths: Vec<String>,
}

#[derive(Debug, Args)]
struct DescribeArgs {
    /// New commit description.
    #[arg(short = 'm', long = "message")]
    message: String,

    /// Target revision (defaults to `@`).
    #[arg(short = 'r', long = "revision", default_value = "@")]
    revision: String,
}

#[derive(Debug, Args)]
struct NewArgs {
    /// Parent revision(s) for the new commit (defaults to `@`).
    parents: Vec<String>,

    /// Optional initial description for the new commit.
    #[arg(short = 'm', long = "message", default_value = "")]
    message: String,

    /// Create the commit without moving `@` onto it.
    #[arg(long = "no-edit", default_value_t = false)]
    no_edit: bool,
}

#[derive(Debug, Args)]
struct DiffArgs {
    /// Revision to diff (defaults to `@`).
    #[arg(short = 'r', long = "revision")]
    revision: Option<String>,

    /// Print changed file paths only (one per line).
    #[arg(long = "name-only", default_value_t = false)]
    name_only: bool,

    /// Print status-letter summary (`A`/`M`/`D path`).
    #[arg(long = "summary", default_value_t = false)]
    summary: bool,

    /// Print diffstat line counts.
    #[arg(long = "stat", default_value_t = false)]
    stat: bool,

    /// Optional path filters.
    paths: Vec<String>,
}

#[derive(Debug, Args)]
struct LogArgs {
    /// Revset expression to display.
    #[arg(short = 'r', long = "revisions")]
    revisions: Option<String>,

    /// Maximum number of commits to show.
    #[arg(short = 'n', long = "limit")]
    limit: Option<usize>,

    /// Omit ASCII graph prefix.
    #[arg(long = "no-graph", default_value_t = false)]
    no_graph: bool,

    /// Output template (e.g. `commit_id`).
    #[arg(short = 'T', long = "template")]
    template: Option<String>,
}

#[derive(Debug, Args)]
struct QueryArgs {
    /// Query command (`revset`, `show`, `status`, `diff`, `log`, `op-log`, `evolog`, `resolve`).
    command: String,

    /// Maximum UTF-8 output bytes (0 uses the server default).
    #[arg(long = "max-bytes", default_value_t = 0)]
    max_bytes: i64,

    /// Arguments forwarded to the server query.
    #[arg(trailing_var_arg = true, allow_hyphen_values = true)]
    args: Vec<String>,
}

#[derive(Debug, Args)]
struct CheckoutArgs {
    /// Target commit hex ID or revset.
    target: String,

    /// Materialize `<target>`'s tree via the read-only `Checkout` RPC without moving `@` on the
    /// server (requires a clean working copy; detaches the workspace until `open` or `checkout <rev>`).
    #[arg(long = "read-only", default_value_t = false)]
    read_only: bool,
}

#[derive(Debug, Args)]
struct RebaseArgs {
    /// Source revisions (rebased together with descendants).
    #[arg(short = 's', long = "source")]
    sources: Vec<String>,

    /// Individual revisions to rebase.
    #[arg(short = 'r', long = "revision")]
    revisions: Vec<String>,

    /// Destination parent revisions.
    #[arg(short = 'd', long = "destination")]
    destinations: Vec<String>,

    /// Insert rebased commits after these revisions.
    #[arg(long = "insert-after")]
    insert_after: Vec<String>,

    /// Insert rebased commits before these revisions.
    #[arg(long = "insert-before")]
    insert_before: Vec<String>,

    /// Skip commits that become empty after rebasing.
    #[arg(long = "skip-emptied", default_value_t = false)]
    skip_emptied: bool,
}

#[derive(Debug, Args)]
struct MergeArgs {
    /// Parent revisions to merge (at least two).
    #[arg(required = true)]
    parents: Vec<String>,

    /// Commit message for the merge commit.
    #[arg(short = 'm', long = "message", default_value = "")]
    message: String,

    /// Optional local bookmark to advance to the merge commit.
    #[arg(long = "bookmark", default_value = "")]
    bookmark: String,
}

#[tokio::main]
async fn main() -> ExitCode {
    let cli = Cli::parse();
    match run(cli).await {
        Ok(code) => code,
        Err(err) => {
            eprintln!("jj-server-thin: {err:#}");
            ExitCode::FAILURE
        }
    }
}

async fn run(cli: Cli) -> Result<ExitCode> {
    let auth = AuthInterceptor::resolve(cli.token_file.as_deref())?;
    let max_bytes = cli.max_message_bytes;
    let json_mode = cli.json;

    match cli.command {
        Command::Open(args) => {
            cmd_open(args, cli.workspace.as_deref(), auth, max_bytes, json_mode).await?;
            Ok(ExitCode::SUCCESS)
        }
        Command::Close => {
            let (root, state) = load_workspace(cli.workspace.as_deref())?;
            let mut client = ThinClient::connect(&state.server_url, auth, max_bytes).await?;
            let resp = client.close_workspace(state.workspace_id.clone()).await?;
            WorkspaceState::remove(&root)?;
            if json_mode {
                println!(
                    "{}",
                    json!({
                        "workspace_id": state.workspace_id,
                        "closed": resp.closed,
                    })
                );
            } else {
                println!("Closed {} (closed={})", state.workspace_id, resp.closed);
            }
            Ok(ExitCode::SUCCESS)
        }
        Command::Sync => {
            let (root, mut state) = load_workspace(cli.workspace.as_deref())?;
            require_initialized_wc(&state)?;
            require_attached(&state)?;
            let scan = scan_workspace(&root, &state)?;
            let count = scan.changes.len();
            let mut conflicted_paths: Vec<String> = Vec::new();
            if count > 0 {
                let mut client = ThinClient::connect(&state.server_url, auth, max_bytes).await?;
                let project_id = state.project_id.clone();
                let workspace_id = state.workspace_id.clone();
                let outcome = client
                    .run_actions_with_progress(
                        &project_id,
                        &workspace_id,
                        scan.changes,
                        vec![],
                        |progress| {
                            persist_snapshot_batch_progress(
                                &root,
                                &mut state,
                                &scan.next_files,
                                scan.scan_start_ns,
                                progress,
                            )
                        },
                    )
                    .await?;
                state.wc_commit_id = outcome.response.wc_commit_id;
                state.wc_change_id = outcome.response.wc_change_id;
                state.operation_id = outcome.response.operation_id;
                conflicted_paths = outcome.response.conflicted_paths;
                match outcome.wc_tree_id {
                    Some(tid) => state.tree_id = tid,
                    None => state.tree_id.clear(),
                }
            }
            state.files = scan.next_files;
            state.last_scan_ns = scan.scan_start_ns;
            state.save(&root)?;
            if json_mode {
                println!(
                    "{}",
                    json!({
                        "workspace_id": state.workspace_id,
                        "uploaded_changes": count,
                        "wc_commit_id": state.wc_commit_id,
                        "operation_id": state.operation_id,
                        "conflicted_paths": conflicted_paths,
                    })
                );
            } else {
                println!(
                    "Synced {count} change(s) to {} (wc_commit_id={})",
                    state.workspace_id, state.wc_commit_id
                );
                if !conflicted_paths.is_empty() {
                    eprintln!("Conflicts in: {}", conflicted_paths.join(", "));
                }
            }
            Ok(ExitCode::SUCCESS)
        }
        Command::Commit(args) => {
            let act = Action {
                action: Some(action::Action::Commit(CommitAction {
                    message: args.message,
                    paths: args.paths,
                })),
            };
            run_single_action(
                cli.workspace.as_deref(),
                auth,
                max_bytes,
                json_mode,
                act,
                true,
            )
            .await?;
            Ok(ExitCode::SUCCESS)
        }
        Command::Describe(args) => {
            let act = Action {
                action: Some(action::Action::Describe(DescribeAction {
                    revision: args.revision,
                    message: args.message,
                })),
            };
            run_single_action(
                cli.workspace.as_deref(),
                auth,
                max_bytes,
                json_mode,
                act,
                false,
            )
            .await?;
            Ok(ExitCode::SUCCESS)
        }
        Command::New(args) => {
            let act = Action {
                action: Some(action::Action::New(NewAction {
                    parent_revisions: args.parents,
                    message: args.message,
                    no_edit: args.no_edit,
                })),
            };
            run_single_action(
                cli.workspace.as_deref(),
                auth,
                max_bytes,
                json_mode,
                act,
                false,
            )
            .await?;
            Ok(ExitCode::SUCCESS)
        }
        Command::Status => {
            run_query_cmd(
                cli.workspace.as_deref(),
                auth,
                max_bytes,
                json_mode,
                "status".to_string(),
                Vec::new(),
                0,
            )
            .await
        }
        Command::Diff(args) => {
            let mut qargs = Vec::new();
            if let Some(rev) = args.revision {
                qargs.push("-r".to_string());
                qargs.push(rev);
            }
            if args.name_only {
                qargs.push("--name-only".to_string());
            }
            if args.summary {
                qargs.push("--summary".to_string());
            }
            if args.stat {
                qargs.push("--stat".to_string());
            }
            if !args.paths.is_empty() {
                qargs.push("--".to_string());
                qargs.extend(args.paths);
            }
            run_query_cmd(
                cli.workspace.as_deref(),
                auth,
                max_bytes,
                json_mode,
                "diff".to_string(),
                qargs,
                0,
            )
            .await
        }
        Command::Log(args) => {
            let mut qargs = Vec::new();
            if let Some(rev) = args.revisions {
                qargs.push("-r".to_string());
                qargs.push(rev);
            }
            if let Some(limit) = args.limit {
                qargs.push("-n".to_string());
                qargs.push(limit.to_string());
            }
            if args.no_graph {
                qargs.push("--no-graph".to_string());
            }
            if let Some(tmpl) = args.template {
                qargs.push("-T".to_string());
                qargs.push(tmpl);
            }
            run_query_cmd(
                cli.workspace.as_deref(),
                auth,
                max_bytes,
                json_mode,
                "log".to_string(),
                qargs,
                0,
            )
            .await
        }
        Command::Query(args) => {
            let cmd = if args.command == "op-log" {
                "op log".to_string()
            } else {
                args.command
            };
            run_query_cmd(
                cli.workspace.as_deref(),
                auth,
                max_bytes,
                json_mode,
                cmd,
                args.args,
                args.max_bytes,
            )
            .await
        }
        Command::Checkout(args) => {
            if !args.read_only {
                let (root, mut state) = load_workspace(cli.workspace.as_deref())?;
                require_initialized_wc(&state)?;
                if state.is_detached() {
                    let scan = scan_files(&root, &state.detached_files, state.last_scan_ns)?;
                    if !scan.changes.is_empty() {
                        bail!(
                            "detached read-only workspace has {} local modification(s); discard \
                             them before running `checkout` to return to @",
                            scan.changes.len()
                        );
                    }
                    let mut client =
                        ThinClient::connect(&state.server_url, auth, max_bytes).await?;
                    let act = Action {
                        action: Some(action::Action::Edit(EditAction {
                            revision: args.target,
                        })),
                    };
                    let outcome = client
                        .run_actions(
                            &state.project_id,
                            &state.workspace_id,
                            Vec::new(),
                            vec![act],
                        )
                        .await?;

                    let root_commit_hex = hex::encode(jj_server_common::ROOT_COMMIT_ID_BYTES);
                    let next_wc_commit_id = outcome.response.wc_commit_id.clone();
                    let next_tree_id = outcome.wc_tree_id.clone().unwrap_or_default();
                    let full_checkout = state.detached_tree_id.is_empty()
                        || (state.detached_tree_id == jj_server_common::EMPTY_TREE_ID_HEX
                            && !state.detached_files.is_empty());
                    let from_tree_id = if full_checkout {
                        String::new()
                    } else {
                        state.detached_tree_id.clone()
                    };
                    let mut changes = Vec::new();
                    let needs_checkout =
                        !next_wc_commit_id.is_empty() && next_wc_commit_id != root_commit_hex;
                    if needs_checkout {
                        let co_resp = client
                            .checkout(
                                state.project_id.clone(),
                                state.repo_id.clone(),
                                from_tree_id,
                                next_wc_commit_id.clone(),
                            )
                            .await?;
                        changes = co_resp.changes;
                    }
                    if full_checkout || !needs_checkout {
                        let target_paths: std::collections::HashSet<String> =
                            changes.iter().map(|c| c.path.clone()).collect();
                        for tracked in state.detached_files.keys() {
                            if !target_paths.contains(tracked.as_str()) {
                                changes.push(jj_server_common::v1::ChangeEntry {
                                    path: tracked.clone(),
                                    kind: jj_server_common::v1::ChangeKind::Delete as i32,
                                    content: Vec::new(),
                                    symlink_target: String::new(),
                                    executable: false,
                                    seq: 0,
                                    file_id: Vec::new(),
                                });
                            }
                        }
                    }

                    validate_server_changes(&changes)?;

                    let mat_start_ns = jj_server_thin::state::current_unix_ns();
                    let mut disk_files = scan.next_files;
                    state.detached_files.clear();
                    state.detached_commit_id = None;
                    state.detached_tree_id.clear();
                    state.wc_change_id = outcome.response.wc_change_id.clone();
                    state.operation_id = outcome.response.operation_id.clone();

                    if !changes.is_empty() {
                        let mut pending_files = disk_files.clone();
                        add_pending_write_placeholders(&mut pending_files, &changes);
                        state.files = pending_files;
                        state.wc_commit_id.clear();
                        state.tree_id.clear();
                        state.materialized = false;
                        state.save(&root).context(
                            "failed to persist pre-materialization state; run `jj-server-thin open` \
                             to resync disk with @",
                        )?;
                        if let Err(err) = materialize_changes(&root, &mut disk_files, &changes) {
                            state.files.extend(disk_files);
                            state.wc_commit_id.clear();
                            state.tree_id.clear();
                            state.materialized = false;
                            let _ = state.save(&root);
                            return Err(err).context(
                                "failed to materialize working-copy changes; run `jj-server-thin \
                                 open` to resync disk with @",
                            );
                        }
                    }
                    state.files = disk_files;
                    state.last_scan_ns = scan.scan_start_ns.min(mat_start_ns);
                    state.wc_commit_id = next_wc_commit_id;
                    state.tree_id = next_tree_id;
                    state.materialized = true;
                    state.save(&root)?;

                    print_action_response(&outcome.response, &state.tree_id, json_mode, false);
                } else {
                    let act = Action {
                        action: Some(action::Action::Edit(EditAction {
                            revision: args.target,
                        })),
                    };
                    run_single_action(
                        cli.workspace.as_deref(),
                        auth,
                        max_bytes,
                        json_mode,
                        act,
                        false,
                    )
                    .await?;
                }
            } else {
                let (root, mut state) = load_workspace(cli.workspace.as_deref())?;
                require_initialized_wc(&state)?;
                let (full_checkout, from_tree_id, cur_disk_files, scan_start_ns) = if state
                    .is_detached()
                {
                    let scan = scan_files(&root, &state.detached_files, state.last_scan_ns)?;
                    if !scan.changes.is_empty() {
                        bail!(
                            "detached read-only workspace has {} local modification(s); discard \
                                 them before running `checkout --read-only`",
                            scan.changes.len()
                        );
                    }
                    let full = state.detached_tree_id.is_empty()
                        || (state.detached_tree_id == jj_server_common::EMPTY_TREE_ID_HEX
                            && !state.detached_files.is_empty());
                    let from = if full {
                        String::new()
                    } else {
                        state.detached_tree_id.clone()
                    };
                    (full, from, scan.next_files, scan.scan_start_ns)
                } else {
                    let scan = scan_workspace(&root, &state)?;
                    if !scan.changes.is_empty() {
                        bail!(
                            "workspace has {} uncommitted local change(s); commit or sync before \
                                 `checkout --read-only`",
                            scan.changes.len()
                        );
                    }
                    let full = !state.materialized
                        || state.tree_id.is_empty()
                        || (state.tree_id == jj_server_common::EMPTY_TREE_ID_HEX
                            && !state.files.is_empty());
                    let from = if full {
                        String::new()
                    } else {
                        state.tree_id.clone()
                    };
                    (full, from, scan.next_files, scan.scan_start_ns)
                };
                let mut client = ThinClient::connect(&state.server_url, auth, max_bytes).await?;
                let resp = client
                    .checkout(
                        state.project_id.clone(),
                        state.repo_id.clone(),
                        from_tree_id,
                        args.target,
                    )
                    .await?;
                let mut changes = resp.changes.clone();
                if full_checkout {
                    let target_paths: std::collections::HashSet<&str> =
                        resp.changes.iter().map(|c| c.path.as_str()).collect();
                    for tracked in cur_disk_files.keys() {
                        if !target_paths.contains(tracked.as_str()) {
                            changes.push(jj_server_common::v1::ChangeEntry {
                                path: tracked.clone(),
                                kind: jj_server_common::v1::ChangeKind::Delete as i32,
                                content: Vec::new(),
                                symlink_target: String::new(),
                                executable: false,
                                seq: 0,
                                file_id: Vec::new(),
                            });
                        }
                    }
                }
                validate_server_changes(&changes)?;
                let mat_start_ns = jj_server_thin::state::current_unix_ns();
                let mut next_detached_files = cur_disk_files.clone();
                if !changes.is_empty() {
                    let saved_wc_commit_id = state.wc_commit_id.clone();
                    let saved_materialized = state.materialized;
                    let mut pending_detached_files = cur_disk_files;
                    add_pending_write_placeholders(&mut pending_detached_files, &changes);
                    // Mark working-copy materialization incomplete and record both current disk
                    // paths and target write paths before touching disk so crashes or errors block
                    // normal commands and let `open` clean up any partially written detached files.
                    state.wc_commit_id.clear();
                    state.materialized = false;
                    state.detached_commit_id = Some(resp.commit_id.clone());
                    state.detached_tree_id.clear();
                    state.detached_files = pending_detached_files;
                    state.save(&root).context(
                        "failed to persist detached pre-materialization state; run `jj-server-thin \
                         open` to resync disk with @",
                    )?;
                    if let Err(err) = materialize_changes(&root, &mut next_detached_files, &changes)
                    {
                        state.detached_files.extend(next_detached_files);
                        let _ = state.save(&root);
                        return Err(err).context(
                            "failed to materialize read-only checkout; run `jj-server-thin open` to \
                             resync disk with @",
                        );
                    }
                    state.wc_commit_id = saved_wc_commit_id;
                    state.materialized = saved_materialized;
                } else {
                    state.detached_commit_id = Some(resp.commit_id.clone());
                }
                state.detached_tree_id = resp.tree_id.clone();
                state.detached_files = next_detached_files;
                state.last_scan_ns = scan_start_ns.min(mat_start_ns);
                state.save(&root)?;
                if json_mode {
                    println!(
                        "{}",
                        json!({
                            "commit_id": resp.commit_id,
                            "tree_id": resp.tree_id,
                            "applied_changes": changes.len(),
                            "read_only": true,
                        })
                    );
                } else {
                    println!(
                        "Checked out {} (read-only, tree {}, {} change(s))",
                        resp.commit_id,
                        resp.tree_id,
                        changes.len()
                    );
                }
            }
            Ok(ExitCode::SUCCESS)
        }
        Command::Rebase(args) => {
            if args.sources.is_empty() && args.revisions.is_empty() {
                bail!("rebase requires at least one --source (-s) or --revision (-r)");
            }
            if args.destinations.is_empty()
                && args.insert_after.is_empty()
                && args.insert_before.is_empty()
            {
                bail!("rebase requires --destination (-d), --insert-after, or --insert-before");
            }
            let act = Action {
                action: Some(action::Action::Rebase(RebaseAction {
                    sources: args.sources,
                    revisions: args.revisions,
                    destinations: args.destinations,
                    insert_after: args.insert_after,
                    insert_before: args.insert_before,
                    skip_emptied: args.skip_emptied,
                })),
            };
            run_single_action(
                cli.workspace.as_deref(),
                auth,
                max_bytes,
                json_mode,
                act,
                false,
            )
            .await?;
            Ok(ExitCode::SUCCESS)
        }
        Command::Merge(args) => {
            if args.parents.len() < 2 {
                bail!("merge requires at least two parent revisions");
            }
            let act = Action {
                action: Some(action::Action::Merge(MergeAction {
                    parent_revisions: args.parents,
                    message: args.message,
                    bookmark_name: args.bookmark,
                })),
            };
            run_single_action(
                cli.workspace.as_deref(),
                auth,
                max_bytes,
                json_mode,
                act,
                true,
            )
            .await?;
            Ok(ExitCode::SUCCESS)
        }
    }
}

async fn cmd_open(
    args: OpenArgs,
    global_workspace: Option<&Path>,
    auth: AuthInterceptor,
    max_bytes: usize,
    json_mode: bool,
) -> Result<()> {
    let raw_server = args
        .server
        .map(|v| v.trim().to_string())
        .filter(|v| !v.is_empty())
        .ok_or_else(|| anyhow::anyhow!("--server (or JJ_SERVER_URL) is required"))?;
    let server = normalize_server_url(&raw_server)?;
    let project = args
        .project
        .map(|v| v.trim().to_string())
        .filter(|v| !v.is_empty())
        .ok_or_else(|| anyhow::anyhow!("--project (or JJ_SERVER_PROJECT) is required"))?;
    let repo = args
        .repo
        .map(|v| v.trim().to_string())
        .filter(|v| !v.is_empty())
        .ok_or_else(|| anyhow::anyhow!("--repo (or JJ_SERVER_REPO) is required"))?;
    let workspace_name = match args.name.trim() {
        "" => "default".to_string(),
        trimmed => trimmed.to_string(),
    };

    let target_dir = args
        .dir
        .or_else(|| global_workspace.map(Path::to_path_buf))
        .unwrap_or_else(|| PathBuf::from("."));
    fs::create_dir_all(&target_dir)
        .with_context(|| format!("failed to create workspace dir {}", target_dir.display()))?;
    let root = fs::canonicalize(&target_dir)
        .with_context(|| format!("failed to canonicalize {}", target_dir.display()))?;

    // Validate `.jj-server-thin` and load any existing `state.json` before calling `open_workspace`
    // so symlinks, permissions, corrupt state, or mismatched workspaces fail closed upfront.
    let prev_state = WorkspaceState::load_optional(&root)?;
    if let Some(prev) = &prev_state {
        let prev_server = prev.server_url.trim().trim_end_matches('/');
        if prev_server != server
            || prev.project_id != project
            || prev.repo_id != repo
            || prev.workspace_name != workspace_name
        {
            bail!(
                "directory {} already belongs to thin workspace {} on {} (project {}, repo {}, \
                 name {}); run `jj-server-thin close` first or open in a clean directory",
                root.display(),
                prev.workspace_id,
                prev.server_url,
                prev.project_id,
                prev.repo_id,
                prev.workspace_name,
            );
        }
        if prev.is_detached() {
            if args.no_checkout {
                if prev.wc_commit_id.is_empty() {
                    bail!(
                        "workspace has an incomplete detached checkout at {}; run `jj-server-thin \
                         open` (without `--no-checkout`) to resync disk with @",
                        prev.detached_commit_id.as_deref().unwrap_or("unknown"),
                    );
                }
                bail!(
                    "workspace is in detached read-only mode at {}; run `jj-server-thin open` \
                     (without `--no-checkout`) or `jj-server-thin checkout <rev>` to restore @",
                    prev.detached_commit_id.as_deref().unwrap_or("unknown"),
                );
            }
            // Skip dirty-detached scanning when a prior detached checkout was interrupted
            // (`wc_commit_id` empty) so `open` can cleanly remove stranded files and restore `@`.
            if !prev.wc_commit_id.is_empty() {
                let scan = scan_files(&root, &prev.detached_files, prev.last_scan_ns)?;
                if !scan.changes.is_empty() {
                    bail!(
                        "detached read-only workspace has {} local modification(s); discard them \
                         before running `open` to restore @",
                        scan.changes.len()
                    );
                }
            }
        }
    }

    let mut client = ThinClient::connect(&server, auth, max_bytes).await?;
    let open_resp = client
        .open_workspace(
            project.clone(),
            repo.clone(),
            workspace_name.clone(),
            args.base.unwrap_or_default(),
        )
        .await?;

    if let Some(prev) = &prev_state
        && prev.workspace_id != open_resp.workspace_id
    {
        bail!(
            "directory {} already belongs to thin workspace {} (server returned {}); \
             run `jj-server-thin close` first or open in a clean directory",
            root.display(),
            prev.workspace_id,
            open_resp.workspace_id,
        );
    }

    let open_start_ns = jj_server_thin::state::current_unix_ns();
    let mut files = BTreeMap::new();
    let mut tree_id = open_resp.tree_id.clone();
    let mut last_scan_ns = open_start_ns;
    let materialized;
    let mut checked_out_changes = 0usize;

    let root_commit_hex = hex::encode(jj_server_common::ROOT_COMMIT_ID_BYTES);
    let needs_checkout =
        !open_resp.wc_commit_id.is_empty() && open_resp.wc_commit_id != root_commit_hex;

    if args.no_checkout {
        if let Some(prev) = &prev_state {
            if prev.wc_commit_id.is_empty() {
                bail!(
                    "cannot reopen workspace {} with `--no-checkout` because a previous \
                     materialization did not complete; run `jj-server-thin open` without \
                     `--no-checkout` to resync disk with @",
                    open_resp.workspace_id,
                );
            }
            if prev.wc_commit_id == open_resp.wc_commit_id {
                files = prev.files.clone();
                tree_id = prev.tree_id.clone();
                last_scan_ns = prev.last_scan_ns;
                materialized = prev.materialized;
            } else if prev.materialized || !prev.files.is_empty() {
                bail!(
                    "cannot reopen materialized workspace {} with `--no-checkout` because @ moved \
                     from {} to {}; run `jj-server-thin open` without `--no-checkout` to update disk",
                    open_resp.workspace_id,
                    prev.wc_commit_id,
                    open_resp.wc_commit_id,
                );
            } else {
                tree_id.clear();
                materialized = false;
            }
        } else {
            // No tree was materialized on disk, so keep `tree_id` empty; a later `open`
            // (without `--no-checkout`) or `checkout --read-only` will fetch a full tree.
            tree_id.clear();
            materialized = false;
        }
    } else if let Some(prev) = prev_state
        .as_ref()
        .filter(|p| p.wc_commit_id == open_resp.wc_commit_id && p.materialized && !p.is_detached())
    {
        // Reopening the same materialized `@`: rebuild the stat cache from durable `@` without
        // overwriting uncommitted local edits on disk. Preserving matching stat stamps and
        // `last_scan_ns` keeps untouched files fast-path clean while modified or locally deleted
        // tracked files are detected on the next scan.
        last_scan_ns = prev.last_scan_ns;
        materialized = true;
        if needs_checkout {
            let co_resp = client
                .checkout(
                    project.clone(),
                    repo.clone(),
                    String::new(),
                    open_resp.wc_commit_id.clone(),
                )
                .await?;
            tree_id = co_resp.tree_id;
            for entry in &co_resp.changes {
                let kind = validate_server_change_entry(entry)?;
                let (cached_kind, sha, len) = match kind {
                    jj_server_common::v1::ChangeKind::File
                    | jj_server_common::v1::ChangeKind::Executable => {
                        let ck = if kind == jj_server_common::v1::ChangeKind::Executable
                            || entry.executable
                        {
                            jj_server_thin::state::CachedKind::Executable
                        } else {
                            jj_server_thin::state::CachedKind::File
                        };
                        (
                            ck,
                            jj_server_thin::sync::sha256_hex(&entry.content),
                            entry.content.len() as u64,
                        )
                    }
                    jj_server_common::v1::ChangeKind::Symlink => (
                        jj_server_thin::state::CachedKind::Symlink,
                        jj_server_thin::sync::sha256_hex(entry.symlink_target.as_bytes()),
                        entry.symlink_target.len() as u64,
                    ),
                    jj_server_common::v1::ChangeKind::Delete
                    | jj_server_common::v1::ChangeKind::Unspecified => continue,
                };
                if let Some(prev_file) = prev.files.get(&entry.path)
                    && prev_file.kind == cached_kind
                    && prev_file.len == len
                    && prev_file.sha256 == sha
                {
                    files.insert(entry.path.clone(), prev_file.clone());
                } else {
                    files.insert(
                        entry.path.clone(),
                        jj_server_thin::state::CachedFile {
                            kind: cached_kind,
                            len,
                            mtime_sec: 0,
                            mtime_nsec: 0,
                            ino: 0,
                            dev: 0,
                            sha256: sha,
                        },
                    );
                }
            }
        }
    } else {
        if let Some(prev) = &prev_state
            && prev.materialized
            && !prev.wc_commit_id.is_empty()
            && !prev.is_detached()
            && prev.wc_commit_id != open_resp.wc_commit_id
            && !args.force
        {
            let scan = scan_workspace(&root, prev)?;
            if !scan.changes.is_empty() {
                bail!(
                    "workspace {} has {} uncommitted local change(s) while remote @ moved from \
                     {} to {}; discard them or rerun `jj-server-thin open --force` to overwrite \
                     local edits with remote @",
                    open_resp.workspace_id,
                    scan.changes.len(),
                    prev.wc_commit_id,
                    open_resp.wc_commit_id,
                );
            }
        }
        let mut changes = Vec::new();
        if needs_checkout {
            let co_resp = client
                .checkout(
                    project.clone(),
                    repo.clone(),
                    String::new(),
                    open_resp.wc_commit_id.clone(),
                )
                .await?;
            tree_id = co_resp.tree_id;
            changes = co_resp.changes;
        }
        if let Some(prev) = &prev_state {
            let prev_disk_files = if prev.is_detached() {
                &prev.detached_files
            } else {
                &prev.files
            };
            files = prev_disk_files.clone();
            let target_paths: std::collections::HashSet<String> =
                changes.iter().map(|c| c.path.clone()).collect();
            for tracked in prev_disk_files.keys() {
                if !target_paths.contains(tracked.as_str()) {
                    changes.push(jj_server_common::v1::ChangeEntry {
                        path: tracked.clone(),
                        kind: jj_server_common::v1::ChangeKind::Delete as i32,
                        content: Vec::new(),
                        symlink_target: String::new(),
                        executable: false,
                        seq: 0,
                        file_id: Vec::new(),
                    });
                }
            }
        }
        checked_out_changes = changes.len();
        last_scan_ns = open_start_ns.min(jj_server_thin::state::current_unix_ns());
        if !changes.is_empty() {
            validate_server_changes(&changes)?;
            let mut pending_files = files.clone();
            add_pending_write_placeholders(&mut pending_files, &changes);
            let mut pending_state = WorkspaceState {
                version: STATE_VERSION,
                server_url: server.clone(),
                project_id: project.clone(),
                repo_id: repo.clone(),
                workspace_name: workspace_name.clone(),
                workspace_id: open_resp.workspace_id.clone(),
                wc_commit_id: String::new(),
                wc_change_id: open_resp.wc_change_id.clone(),
                tree_id: String::new(),
                operation_id: open_resp.operation_id.clone(),
                materialized: false,
                last_scan_ns: 0,
                files: pending_files,
                detached_commit_id: None,
                detached_tree_id: String::new(),
                detached_files: BTreeMap::new(),
            };
            pending_state.save(&root)?;
            if let Err(err) = materialize_changes(&root, &mut files, &changes) {
                pending_state.files.extend(files);
                let _ = pending_state.save(&root);
                return Err(err).context(
                    "failed to materialize workspace; run `jj-server-thin open` to resync disk with @",
                );
            }
        }
        materialized = true;
    }

    let state = WorkspaceState {
        version: STATE_VERSION,
        server_url: server,
        project_id: project,
        repo_id: repo,
        workspace_name,
        workspace_id: open_resp.workspace_id.clone(),
        wc_commit_id: open_resp.wc_commit_id.clone(),
        wc_change_id: open_resp.wc_change_id.clone(),
        tree_id: tree_id.clone(),
        operation_id: open_resp.operation_id.clone(),
        materialized,
        last_scan_ns,
        files,
        detached_commit_id: None,
        detached_tree_id: String::new(),
        detached_files: BTreeMap::new(),
    };
    state.save(&root)?;

    if json_mode {
        println!(
            "{}",
            json!({
                "workspace_id": open_resp.workspace_id,
                "wc_commit_id": open_resp.wc_commit_id,
                "wc_change_id": open_resp.wc_change_id,
                "operation_id": open_resp.operation_id,
                "tree_id": tree_id,
                "checked_out_changes": checked_out_changes,
            })
        );
    } else {
        println!(
            "Opened {} at {} (tree {}, {} file(s) materialized)",
            open_resp.workspace_id, open_resp.wc_commit_id, tree_id, checked_out_changes
        );
    }
    Ok(())
}

async fn run_single_action(
    workspace_override: Option<&Path>,
    auth: AuthInterceptor,
    max_bytes: usize,
    json_mode: bool,
    act: Action,
    print_created_commit: bool,
) -> Result<()> {
    let (root, mut state) = load_workspace(workspace_override)?;
    require_initialized_wc(&state)?;
    require_attached(&state)?;
    let scan = scan_workspace(&root, &state)?;
    let mut client = ThinClient::connect(&state.server_url, auth, max_bytes).await?;

    let project_id = state.project_id.clone();
    let workspace_id = state.workspace_id.clone();
    let outcome = client
        .run_actions_with_progress(
            &project_id,
            &workspace_id,
            scan.changes,
            vec![act],
            |progress| {
                persist_snapshot_batch_progress(
                    &root,
                    &mut state,
                    &scan.next_files,
                    scan.scan_start_ns,
                    progress,
                )
            },
        )
        .await?;

    validate_server_changes(&outcome.response.working_copy_changes)?;

    let was_materialized = state.materialized;
    let next_wc_commit_id = outcome.response.wc_commit_id.clone();
    let next_tree_id = outcome.wc_tree_id.unwrap_or_default();
    state.files = scan.next_files;
    state.last_scan_ns = scan
        .scan_start_ns
        .min(jj_server_thin::state::current_unix_ns());
    state.wc_change_id = outcome.response.wc_change_id.clone();
    state.operation_id = outcome.response.operation_id.clone();

    if !outcome.response.working_copy_changes.is_empty() {
        let mut pending_files = state.files.clone();
        add_pending_write_placeholders(&mut pending_files, &outcome.response.working_copy_changes);
        let mut mat_files = std::mem::replace(&mut state.files, pending_files);
        state.wc_commit_id.clear();
        state.tree_id.clear();
        state.materialized = false;
        state.save(&root).context(
            "failed to persist pre-materialization state; run `jj-server-thin open` to resync disk \
             with @",
        )?;
        let mat_res = materialize_changes(
            &root,
            &mut mat_files,
            &outcome.response.working_copy_changes,
        );
        if let Err(err) = mat_res {
            state.files.extend(mat_files);
            state.wc_commit_id.clear();
            state.tree_id.clear();
            state.materialized = false;
            let _ = state.save(&root);
            return Err(err).context(
                "failed to materialize working-copy changes; run `jj-server-thin open` to resync \
                 disk with @",
            );
        }
        state.files = mat_files;
    }
    state.wc_commit_id = next_wc_commit_id;
    state.tree_id = next_tree_id;
    state.materialized = was_materialized;
    state.save(&root)?;

    print_action_response(
        &outcome.response,
        &state.tree_id,
        json_mode,
        print_created_commit,
    );
    Ok(())
}

fn print_action_response(
    resp: &jj_server_common::v1::RunActionsResponse,
    tree_id: &str,
    json_mode: bool,
    print_created_commit: bool,
) {
    if json_mode {
        println!(
            "{}",
            json!({
                "commit": resp.created_commit_id,
                "created_commit_id": resp.created_commit_id,
                "wc_commit_id": resp.wc_commit_id,
                "wc_change_id": resp.wc_change_id,
                "operation_id": resp.operation_id,
                "tree_id": tree_id,
                "touched_commit_ids": resp.touched_commit_ids,
                "conflicted_paths": resp.conflicted_paths,
                "output": resp.output,
            })
        );
    } else {
        if !resp.output.is_empty() {
            print!("{}", resp.output);
            if !resp.output.ends_with('\n') {
                println!();
            }
        }
        if print_created_commit
            && !resp.created_commit_id.is_empty()
            && !resp.output.contains(&resp.created_commit_id)
        {
            println!("Committed {}", resp.created_commit_id);
        }
        if !resp.conflicted_paths.is_empty() {
            eprintln!("Conflicts in: {}", resp.conflicted_paths.join(", "));
        }
    }
}

async fn run_query_cmd(
    workspace_override: Option<&Path>,
    auth: AuthInterceptor,
    max_bytes: usize,
    json_mode: bool,
    command: String,
    args: Vec<String>,
    query_max_bytes: i64,
) -> Result<ExitCode> {
    let (root, mut state) = load_workspace(workspace_override)?;
    require_initialized_wc(&state)?;
    let query_params = QueryParams {
        command,
        args,
        max_bytes: query_max_bytes,
    };
    validate_query_params(&query_params)?;
    let detached = state.is_detached();
    let (inline_changes, next_scan) = if detached {
        (Vec::new(), None)
    } else {
        let scan = scan_workspace(&root, &state)?;
        (scan.changes, Some((scan.next_files, scan.scan_start_ns)))
    };
    let mut client = ThinClient::connect(&state.server_url, auth, max_bytes).await?;

    let had_changes = !inline_changes.is_empty();
    let project_id = state.project_id.clone();
    let workspace_id = state.workspace_id.clone();
    let resp = client
        .query_with_progress(
            &project_id,
            &workspace_id,
            inline_changes,
            query_params,
            |progress| {
                if let Some((ref next_files, scan_start_ns)) = next_scan {
                    persist_snapshot_batch_progress(
                        &root,
                        &mut state,
                        next_files,
                        scan_start_ns,
                        progress,
                    )?;
                }
                Ok(())
            },
        )
        .await?;

    if let Some((next_files, scan_start_ns)) = next_scan {
        state.files = next_files;
        state.last_scan_ns = scan_start_ns;
    }
    if had_changes {
        state.tree_id.clear();
        if !resp.wc_commit_id.is_empty() {
            state.wc_commit_id = resp.wc_commit_id.clone();
        }
    } else if !resp.wc_commit_id.is_empty() && resp.wc_commit_id != state.wc_commit_id {
        eprintln!(
            "note: remote @ moved from {} to {}; run `jj-server-thin open` to resync",
            state.wc_commit_id, resp.wc_commit_id
        );
    }
    if !resp.operation_id.is_empty() {
        state.operation_id = resp.operation_id.clone();
    }
    state.save(&root)?;

    if json_mode {
        println!(
            "{}",
            json!({
                "output": resp.output,
                "exit_code": resp.exit_code,
                "wc_commit_id": resp.wc_commit_id,
                "operation_id": resp.operation_id,
                "resolved_commit_ids": resp.resolved_commit_ids,
                "truncated": resp.truncated,
            })
        );
    } else if !resp.output.is_empty() {
        print!("{}", resp.output);
        if !resp.output.ends_with('\n') {
            println!();
        }
    }

    let code = u8::try_from(resp.exit_code).unwrap_or(1);
    Ok(ExitCode::from(code))
}

fn require_initialized_wc(state: &WorkspaceState) -> Result<()> {
    if state.wc_commit_id.is_empty() {
        bail!(
            "workspace {} has an incomplete working-copy materialization; run `jj-server-thin open` \
             to resync disk with @ (or `jj-server-thin close` to remove it)",
            state.workspace_id
        );
    }
    Ok(())
}

fn require_attached(state: &WorkspaceState) -> Result<()> {
    if let Some(detached) = &state.detached_commit_id {
        bail!(
            "workspace {} is in detached read-only mode at {detached}; return to @ via \
             `jj-server-thin open` or `jj-server-thin checkout <rev>` before running mutating commands",
            state.workspace_id
        );
    }
    Ok(())
}

fn load_workspace(workspace_override: Option<&Path>) -> Result<(PathBuf, WorkspaceState)> {
    match workspace_override {
        Some(dir) => {
            let root = fs::canonicalize(dir)
                .with_context(|| format!("failed to resolve workspace {}", dir.display()))?;
            let state = WorkspaceState::load(&root)?;
            Ok((root, state))
        }
        None => {
            let cwd = std::env::current_dir().context("failed to resolve current directory")?;
            WorkspaceState::discover(&cwd)
        }
    }
}

fn placeholder_cached_file() -> CachedFile {
    CachedFile {
        kind: CachedKind::File,
        len: 0,
        mtime_sec: 0,
        mtime_nsec: 0,
        ino: 0,
        dev: 0,
        sha256: String::new(),
    }
}

fn add_pending_write_placeholders(
    files: &mut BTreeMap<String, CachedFile>,
    changes: &[jj_server_common::v1::ChangeEntry],
) {
    for change in changes {
        if change.kind != jj_server_common::v1::ChangeKind::Delete as i32 {
            files
                .entry(change.path.clone())
                .or_insert_with(placeholder_cached_file);
        }
    }
}

fn persist_snapshot_batch_progress(
    root: &Path,
    state: &mut WorkspaceState,
    next_files: &BTreeMap<String, CachedFile>,
    scan_start_ns: i128,
    progress: SnapshotBatchProgress,
) -> Result<()> {
    if !progress.wc_commit_id.is_empty() {
        state.wc_commit_id = progress.wc_commit_id;
    }
    if !progress.wc_change_id.is_empty() {
        state.wc_change_id = progress.wc_change_id;
    }
    if !progress.operation_id.is_empty() {
        state.operation_id = progress.operation_id;
    }
    match progress.wc_tree_id {
        Some(tid) => state.tree_id = tid,
        None => state.tree_id.clear(),
    }
    for (path, is_delete) in progress.committed_paths {
        if is_delete {
            state.files.remove(&path);
        } else if let Some(cached) = next_files.get(&path) {
            state.files.insert(path, cached.clone());
        }
    }
    // Keep `last_scan_ns` at or before the previous scan timestamp so uncommitted files from
    // later batches stay covered by their original racy-mtime window if a subsequent batch fails.
    if state.last_scan_ns > 0 {
        state.last_scan_ns = state.last_scan_ns.min(scan_start_ns);
    }
    state
        .save(root)
        .context("failed to persist intermediate snapshot batch progress")
}
