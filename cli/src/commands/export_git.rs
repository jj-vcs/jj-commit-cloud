// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! `jj cc export-git` command wrapping [`GitExporter`] to materialize Commit Cloud history into Git.
//!
//! Export is strictly read-only on Commit Cloud (`GetOpHeads` plus read RPCs only, never
//! `ReconcileOpHeads`) unless `--project-id` is explicitly passed; divergent operation heads must
//! be reconciled with write credentials first.

use std::path::PathBuf;

use cc_lib::git_bridge::{GitExportOptions, GitExporter};
use cc_lib::util::{CommitCloudConfig, run_on_tokio};
use clap::Parser;
use jj_cli::cli_util::CommandHelper;
use jj_cli::command_error::{CommandError, user_error};

#[derive(Parser, Clone, Debug)]
pub struct ExportGitArgs {
    /// Destination Git repository directory (initialized automatically if absent)
    #[arg(long)]
    pub git_dir: PathBuf,

    /// Remote Commit Cloud gRPC server URL (defaults to current workspace's `server_url`)
    #[arg(long)]
    pub server: Option<String>,

    /// Source Commit Cloud repository ID (defaults to current workspace's `repo_id`)
    #[arg(long)]
    pub repo_id: Option<String>,

    /// Optional shared Commit Cloud project ID owning immutable objects (passing `--project-id`
    /// verifies project binding via `RegisterRepository`; omit when using read-only credentials)
    #[arg(long)]
    pub project_id: Option<String>,

    /// Initialize destination as a bare Git repository when creating a new directory
    #[arg(long)]
    pub bare: bool,

    /// Overwrite existing non-fast-forward Git branches in an existing destination repository
    #[arg(short = 'f', long)]
    pub force: bool,
}

pub async fn cmd_export_git(
    command_helper: &CommandHelper,
    args: &ExportGitArgs,
) -> Result<(), CommandError> {
    if args.repo_id.as_deref().is_some_and(|s| s.trim().is_empty()) {
        return Err(user_error("--repo-id must not be empty or whitespace"));
    }
    if args
        .project_id
        .as_deref()
        .is_some_and(|s| s.trim().is_empty())
    {
        return Err(user_error("--project-id must not be empty or whitespace"));
    }

    let (server_url, repo_id) = match (&args.server, &args.repo_id) {
        (Some(s), Some(r)) => (s.clone(), r.clone()),
        (s_opt, r_opt) => {
            let store_hint = command_helper
                .workspace_loader()
                .map(|w| w.repo_path().to_path_buf())
                .unwrap_or_else(|_| command_helper.cwd().to_path_buf());
            let cfg = CommitCloudConfig::load_from_store(&store_hint).map_err(|e| {
                user_error(format!(
                    "Pass --server and --repo-id or run inside a Commit Cloud workspace: {e}"
                ))
            })?;
            (
                s_opt.clone().unwrap_or(cfg.server_url),
                r_opt.clone().unwrap_or(cfg.repo_id),
            )
        }
    };

    // Pass only an explicit `--project-id` CLI flag rather than falling back to workspace
    // `cfg.project_id`. `GitExporter` validates an explicit `project_id` via `RegisterRepository`
    // (until a read-only `GetRepository` RPC is added), so omitting the workspace fallback keeps
    // `jj cc export-git` strictly read-only inside Commit Cloud workspaces while letting the
    // server resolve `repo_id`'s bound project namespace on object reads.
    let opts = GitExportOptions {
        git_dir: args.git_dir.clone(),
        server_url,
        repo_id: repo_id.clone(),
        project_id: args.project_id.clone(),
        bare: args.bare,
        force: args.force,
    };

    let report = run_on_tokio(async move { GitExporter::new(opts).run().await })
        .await
        .map_err(|e| user_error(format!("Git export failed: {e}")))?;

    for name in &report.skipped_bookmarks {
        eprintln!(
            "Warning: Skipped bookmark {name:?}: not a valid Git branch name or targets the virtual root commit"
        );
    }
    for name in &report.skipped_conflicted_bookmarks {
        eprintln!(
            "Warning: Skipped conflicted bookmark {name:?}: resolve with `jj bookmark set {name:?} -r <rev>` before exporting"
        );
    }
    if report.unbookmarked_heads_count > 0 {
        let noun = if report.unbookmarked_heads_count == 1 {
            "visible head has"
        } else {
            "visible heads have"
        };
        eprintln!(
            "Warning: {} unbookmarked {noun} no exported Git branch ref (remote bookmarks and tags are not exported in M1); those commits were written to the Git object database without branch refs and may be pruned by `git gc`. Create local bookmarks with `jj bookmark create <name> -r <rev>` to keep them referenced.",
            report.unbookmarked_heads_count
        );
    }
    if report.skipped_remote_bookmarks_count > 0 {
        let noun = if report.skipped_remote_bookmarks_count == 1 {
            "remote bookmark was"
        } else {
            "remote bookmarks were"
        };
        eprintln!(
            "Note: {} {noun} not exported (remote bookmarks and tags are not exported in M1).",
            report.skipped_remote_bookmarks_count
        );
    }
    println!(
        "Exported Commit Cloud repository {} to {}",
        repo_id,
        args.git_dir.display()
    );
    println!(
        "  Commits: {}, Trees: {}, Blobs: {}, Bookmarks: {}",
        report.commits_exported,
        report.trees_exported,
        report.blobs_exported,
        report.bookmarks_exported
    );
    Ok(())
}
