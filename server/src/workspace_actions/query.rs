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

//! Bounded, non-interactive read queries (`status`, `diff`, `log`, `show`, `op log`, `evolog`,
//! `resolve`, `revset`) rendered in the text format thin `jj` clients parse.

use std::fmt::Write as _;
use std::pin::pin;
use std::sync::Arc;

use futures::{StreamExt as _, TryStreamExt as _};
use jj_lib::backend::{BackendError, CommitId, Timestamp};
use jj_lib::commit::Commit;
use jj_lib::conflicts::{ConflictMarkerStyle, ConflictMaterializeOptions, materialize_tree_value};
use jj_lib::diff_presentation::LineCompareMode;
use jj_lib::diff_presentation::unified::{DiffLineType, git_diff_part, unified_diff_hunks};
use jj_lib::evolution::walk_predecessors;
use jj_lib::hex_util::encode_reverse_hex;
use jj_lib::matchers::{EverythingMatcher, Matcher};
use jj_lib::merge::Diff;
use jj_lib::merged_tree::MergedTree;
use jj_lib::object_id::ObjectId as _;
use jj_lib::op_walk;
use jj_lib::ref_name::WorkspaceName;
use jj_lib::repo::{ReadonlyRepo, Repo as _};

use super::revset_eval::{
    build_path_matcher, evaluate_commits, evaluate_single_commit, evaluate_union_commits,
};

pub(crate) const DEFAULT_QUERY_MAX_BYTES: usize = 65_536;
const DEFAULT_LIST_LIMIT: usize = 100;

pub(crate) struct QueryExecutionResult {
    pub output: String,
    pub exit_code: i32,
    pub resolved_commit_ids: Vec<String>,
    pub truncated: bool,
}

type QueryOutput = (String, i32, Vec<String>);

#[derive(Clone, Copy, PartialEq, Eq)]
enum DiffFormatMode {
    NameOnly,
    Summary,
    Stat,
    GitUnified,
}

fn backend_err(err: BackendError) -> tonic::Status {
    tonic::Status::internal(format!("jj query backend error: {err}"))
}

pub(crate) fn format_timestamp(ts: &Timestamp) -> String {
    let millis = ts.timestamp.0;
    let formatted = jiff::Timestamp::from_millisecond(millis)
        .ok()
        .and_then(|t| {
            let offset = jiff::tz::Offset::from_seconds(ts.tz_offset.saturating_mul(60)).ok()?;
            Some(
                t.to_zoned(jiff::tz::TimeZone::fixed(offset))
                    .strftime("%Y-%m-%d %H:%M:%S %:z")
                    .to_string(),
            )
        });
    formatted.unwrap_or_else(|| format!("{millis}ms"))
}

fn short(hex: &str, len: usize) -> &str {
    &hex[..hex.len().min(len)]
}

fn format_commit_oneliner(repo: &ReadonlyRepo, commit: &Commit) -> String {
    let rev_hex = encode_reverse_hex(commit.change_id().as_bytes());
    let commit_hex = commit.id().hex();
    let bookmarks: Vec<&str> = repo
        .view()
        .local_bookmarks_for_commit(commit.id())
        .map(|(name, _)| name.as_str())
        .collect();
    let bm_part = if bookmarks.is_empty() {
        String::new()
    } else {
        format!(" {}", bookmarks.join(" "))
    };
    let conflict_part = if commit.has_conflict() {
        " (conflict)"
    } else {
        ""
    };
    let desc = commit
        .description()
        .lines()
        .next()
        .filter(|s| !s.is_empty())
        .unwrap_or("(no description set)");
    let author_email = if commit.author().email.is_empty() {
        "(no email set)"
    } else {
        commit.author().email.as_str()
    };
    format!(
        "{} {author_email} {}{bm_part} {}{conflict_part} {desc}",
        short(&rev_hex, 8),
        format_timestamp(&commit.committer().timestamp),
        short(&commit_hex, 8)
    )
}

fn cap_utf8_output(mut s: String, max_bytes: i64) -> (String, bool) {
    let cap = if max_bytes <= 0 {
        DEFAULT_QUERY_MAX_BYTES
    } else {
        usize::try_from(max_bytes).unwrap_or(usize::MAX)
    };
    if s.len() <= cap {
        return (s, false);
    }
    let mut end = cap;
    while end > 0 && !s.is_char_boundary(end) {
        end -= 1;
    }
    s.truncate(end);
    (s, true)
}

async fn render_tree_diff(
    repo: &ReadonlyRepo,
    from_tree: &MergedTree,
    to_tree: &MergedTree,
    matcher: &dyn Matcher,
    mode: DiffFormatMode,
) -> Result<String, tonic::Status> {
    let mut out = String::new();
    let store = repo.store();
    let mat_opts = ConflictMaterializeOptions {
        marker_style: ConflictMarkerStyle::Diff,
        marker_len: None,
        merge: store.merge_options().clone(),
    };
    let mut stream = from_tree.diff(to_tree, matcher);
    let (mut stat_files, mut stat_added, mut stat_removed) = (0usize, 0usize, 0usize);

    while let Some(entry) = stream.next().await {
        let path_str = entry.path.as_internal_file_string().to_string();
        let values = entry.values.map_err(backend_err)?;
        match mode {
            DiffFormatMode::NameOnly => {
                let _ = writeln!(out, "{path_str}");
            }
            DiffFormatMode::Summary => {
                let status_ch = if values.before.is_absent() {
                    'A'
                } else if values.after.is_absent() {
                    'D'
                } else {
                    'M'
                };
                let _ = writeln!(out, "{status_ch} {path_str}");
            }
            DiffFormatMode::Stat | DiffFormatMode::GitUnified => {
                let before_mat =
                    materialize_tree_value(store, &entry.path, values.before, from_tree.labels())
                        .await
                        .map_err(backend_err)?;
                let after_mat =
                    materialize_tree_value(store, &entry.path, values.after, to_tree.labels())
                        .await
                        .map_err(backend_err)?;
                let left = git_diff_part(&entry.path, before_mat, &mat_opts)
                    .await
                    .map_err(|e| tonic::Status::internal(format!("diff part error: {e}")))?;
                let right = git_diff_part(&entry.path, after_mat, &mat_opts)
                    .await
                    .map_err(|e| tonic::Status::internal(format!("diff part error: {e}")))?;

                if mode == DiffFormatMode::Stat {
                    let hunks = unified_diff_hunks(
                        Diff::new(
                            AsRef::as_ref(&left.content.contents),
                            AsRef::as_ref(&right.content.contents),
                        ),
                        0,
                        LineCompareMode::Exact,
                    );
                    let (mut file_add, mut file_rem) = (0usize, 0usize);
                    for h in hunks {
                        for (lt, _) in h.lines {
                            match lt {
                                DiffLineType::Added => file_add += 1,
                                DiffLineType::Removed => file_rem += 1,
                                DiffLineType::Context => {}
                            }
                        }
                    }
                    stat_files += 1;
                    stat_added += file_add;
                    stat_removed += file_rem;
                    let _ = writeln!(
                        out,
                        "{path_str} | {} (+{file_add}, -{file_rem})",
                        file_add + file_rem
                    );
                    continue;
                }

                let _ = writeln!(out, "diff --git a/{path_str} b/{path_str}");
                match (left.mode, right.mode) {
                    (None, Some(rm)) => {
                        let _ = writeln!(out, "new file mode {rm}");
                        let _ = writeln!(out, "index {}..{}", left.hash, right.hash);
                        let _ = writeln!(out, "--- /dev/null");
                        let _ = writeln!(out, "+++ b/{path_str}");
                    }
                    (Some(lm), None) => {
                        let _ = writeln!(out, "deleted file mode {lm}");
                        let _ = writeln!(out, "index {}..{}", left.hash, right.hash);
                        let _ = writeln!(out, "--- a/{path_str}");
                        let _ = writeln!(out, "+++ /dev/null");
                    }
                    (Some(lm), Some(rm)) => {
                        if lm != rm {
                            let _ = writeln!(out, "old mode {lm}");
                            let _ = writeln!(out, "new mode {rm}");
                        }
                        let _ = writeln!(out, "index {}..{}", left.hash, right.hash);
                        let _ = writeln!(out, "--- a/{path_str}");
                        let _ = writeln!(out, "+++ b/{path_str}");
                    }
                    (None, None) => continue,
                }
                if left.content.is_binary || right.content.is_binary {
                    let _ = writeln!(out, "Binary files differ");
                    continue;
                }
                let hunks = unified_diff_hunks(
                    Diff::new(
                        AsRef::as_ref(&left.content.contents),
                        AsRef::as_ref(&right.content.contents),
                    ),
                    3,
                    LineCompareMode::Exact,
                );
                for hunk in hunks {
                    let l_len = hunk.left_line_range.len();
                    let r_len = hunk.right_line_range.len();
                    let l_start = hunk.left_line_range.start + usize::from(l_len != 0);
                    let r_start = hunk.right_line_range.start + usize::from(r_len != 0);
                    let _ = writeln!(out, "@@ -{l_start},{l_len} +{r_start},{r_len} @@");
                    for (line_type, tokens) in hunk.lines {
                        out.push(match line_type {
                            DiffLineType::Context => ' ',
                            DiffLineType::Removed => '-',
                            DiffLineType::Added => '+',
                        });
                        let mut ended_with_nl = false;
                        for (_, bytes) in tokens {
                            ended_with_nl = bytes.ends_with(b"\n");
                            out.push_str(&String::from_utf8_lossy(bytes));
                        }
                        if !ended_with_nl {
                            out.push_str("\n\\ No newline at end of file\n");
                        }
                    }
                }
            }
        }
    }
    if mode == DiffFormatMode::Stat {
        let _ = writeln!(
            out,
            "{stat_files} files changed, {stat_added} insertions(+), {stat_removed} deletions(-)"
        );
    }
    Ok(out)
}

/// Pulls the value for a flag that takes an argument, from `--flag=value` or the next arg.
fn flag_value(args: &[String], i: &mut usize, what: &str) -> Result<String, tonic::Status> {
    let arg = &args[*i];
    if let Some((_, v)) = arg.split_once('=') {
        return Ok(v.to_string());
    }
    *i += 1;
    args.get(*i)
        .cloned()
        .ok_or_else(|| tonic::Status::invalid_argument(format!("{arg} requires {what}")))
}

fn parse_limit(raw: &str) -> Result<usize, tonic::Status> {
    raw.parse::<usize>()
        .map_err(|_| tonic::Status::invalid_argument(format!("invalid limit {raw:?}")))
}

fn flag_name(arg: &str) -> &str {
    arg.split_once('=').map_or(arg, |(name, _)| name)
}

/// Executes a bounded read query on an already snapshotted repository.
pub(crate) async fn execute_query(
    repo: &Arc<ReadonlyRepo>,
    workspace_name: &WorkspaceName,
    wc_commit: &Commit,
    command: &str,
    args: &[String],
    max_bytes: i64,
) -> Result<QueryExecutionResult, tonic::Status> {
    let normalized_cmd = command.trim();
    let (effective_cmd, effective_args): (&str, &[String]) =
        if normalized_cmd == "op" && args.first().map(String::as_str) == Some("log") {
            ("op log", &args[1..])
        } else {
            (normalized_cmd, args)
        };

    let (raw_output, exit_code, resolved_commit_ids) = match effective_cmd {
        "status" | "st" => query_status(repo, wc_commit).await?,
        "diff" => query_diff(repo, workspace_name, wc_commit, effective_args).await?,
        "log" => query_log(repo, workspace_name, wc_commit, effective_args).await?,
        "show" => query_show(repo, workspace_name, effective_args).await?,
        "op log" | "op-log" => query_op_log(repo, effective_args).await?,
        "evolog" | "obslog" => query_evolog(repo, workspace_name, effective_args).await?,
        "resolve" => query_resolve(repo, workspace_name, effective_args).await?,
        "revset" | "resolve-revset" => {
            let expr = effective_args.first().map(String::as_str).unwrap_or("@");
            let commits = evaluate_commits(repo.as_ref(), workspace_name, expr).await?;
            let hexes: Vec<String> = commits.iter().map(|c| c.id().hex()).collect();
            let body = hexes.iter().map(|h| format!("{h}\n")).collect::<String>();
            (body, 0, hexes)
        }
        other => {
            return Err(tonic::Status::invalid_argument(format!(
                "unsupported Query command {other:?}; supported commands: status, diff, log, show, \
                 op log, evolog, resolve, revset"
            )));
        }
    };
    let (output, truncated) = cap_utf8_output(raw_output, max_bytes);
    Ok(QueryExecutionResult {
        output,
        exit_code,
        resolved_commit_ids,
        truncated,
    })
}

async fn query_status(
    repo: &Arc<ReadonlyRepo>,
    wc_commit: &Commit,
) -> Result<QueryOutput, tonic::Status> {
    let mut out = String::new();
    let parent_tree = wc_commit
        .parent_tree(repo.index())
        .await
        .map_err(backend_err)?;
    let wc_tree = wc_commit.tree();
    let summary = render_tree_diff(
        repo,
        &parent_tree,
        &wc_tree,
        &EverythingMatcher,
        DiffFormatMode::Summary,
    )
    .await?;
    if summary.is_empty() {
        let _ = writeln!(out, "The working copy has no changes.");
    } else {
        let _ = writeln!(out, "Working copy changes:");
        out.push_str(&summary);
    }
    let _ = writeln!(
        out,
        "Working copy  (@) : {}",
        format_commit_oneliner(repo, wc_commit)
    );
    for parent in &wc_commit.parents().await.map_err(backend_err)? {
        let _ = writeln!(
            out,
            "Parent commit (@-): {}",
            format_commit_oneliner(repo, parent)
        );
    }
    if wc_tree.has_conflict() {
        let _ = writeln!(out, "There are unresolved conflicts at these paths:");
        let mut conflicts = wc_tree.conflicts();
        while let Some((path, res)) = conflicts.next().await {
            res.map_err(backend_err)?;
            let _ = writeln!(out, "{}", path.as_internal_file_string());
        }
    }
    Ok((out, 0, vec![wc_commit.id().hex()]))
}

async fn query_diff(
    repo: &Arc<ReadonlyRepo>,
    workspace_name: &WorkspaceName,
    wc_commit: &Commit,
    args: &[String],
) -> Result<QueryOutput, tonic::Status> {
    let mut revisions: Vec<String> = Vec::new();
    let mut from_rev: Option<String> = None;
    let mut to_rev: Option<String> = None;
    let mut mode = DiffFormatMode::GitUnified;
    let mut paths: Vec<String> = Vec::new();
    let mut passthrough = false;
    let mut i = 0;
    while i < args.len() {
        let arg = &args[i];
        if passthrough {
            paths.push(arg.clone());
        } else {
            match flag_name(arg) {
                "--" => passthrough = true,
                "--name-only" => mode = DiffFormatMode::NameOnly,
                "-s" | "--summary" => mode = DiffFormatMode::Summary,
                "--stat" => mode = DiffFormatMode::Stat,
                "--git" => mode = DiffFormatMode::GitUnified,
                "-r" | "--revisions" | "--revision" => {
                    revisions.push(flag_value(args, &mut i, "a revision argument")?);
                }
                "-f" | "--from" => {
                    from_rev = Some(flag_value(args, &mut i, "a revision argument")?)
                }
                "-t" | "--to" => to_rev = Some(flag_value(args, &mut i, "a revision argument")?),
                s if s.starts_with('-') => {
                    return Err(tonic::Status::invalid_argument(format!(
                        "unsupported diff flag {s:?}"
                    )));
                }
                _ => paths.push(arg.clone()),
            }
        }
        i += 1;
    }
    let matcher = build_path_matcher(&paths)?;

    if from_rev.is_some() || to_rev.is_some() {
        if !revisions.is_empty() {
            return Err(tonic::Status::invalid_argument(
                "cannot combine -r/--revisions with --from/--to in diff",
            ));
        }
        let from_c = evaluate_single_commit(
            repo.as_ref(),
            workspace_name,
            from_rev.as_deref().unwrap_or("@"),
        )
        .await?;
        let to_c = evaluate_single_commit(
            repo.as_ref(),
            workspace_name,
            to_rev.as_deref().unwrap_or("@"),
        )
        .await?;
        let text =
            render_tree_diff(repo, &from_c.tree(), &to_c.tree(), matcher.as_ref(), mode).await?;
        let mut resolved = vec![to_c.id().hex()];
        if from_c.id() != to_c.id() {
            resolved.insert(0, from_c.id().hex());
        }
        return Ok((text, 0, resolved));
    }

    if !revisions.is_empty() {
        let commits = evaluate_union_commits(repo.as_ref(), workspace_name, &revisions).await?;
        let mut out = String::new();
        let mut resolved = Vec::with_capacity(commits.len());
        for c in commits.iter().rev() {
            resolved.push(c.id().hex());
            let p_tree = c.parent_tree(repo.index()).await.map_err(backend_err)?;
            out.push_str(
                &render_tree_diff(repo, &p_tree, &c.tree(), matcher.as_ref(), mode).await?,
            );
        }
        return Ok((out, 0, resolved));
    }

    let parent_tree = wc_commit
        .parent_tree(repo.index())
        .await
        .map_err(backend_err)?;
    let text = render_tree_diff(
        repo,
        &parent_tree,
        &wc_commit.tree(),
        matcher.as_ref(),
        mode,
    )
    .await?;
    Ok((text, 0, vec![wc_commit.id().hex()]))
}

async fn query_log(
    repo: &Arc<ReadonlyRepo>,
    workspace_name: &WorkspaceName,
    wc_commit: &Commit,
    args: &[String],
) -> Result<QueryOutput, tonic::Status> {
    let mut revisions: Vec<String> = Vec::new();
    let mut limit: Option<usize> = None;
    let mut no_graph = false;
    let mut template: Option<String> = None;
    let mut show_summary = false;
    let mut show_patch = false;
    let mut paths: Vec<String> = Vec::new();
    let mut passthrough = false;
    let mut i = 0;
    while i < args.len() {
        let arg = &args[i];
        if passthrough {
            paths.push(arg.clone());
        } else {
            match flag_name(arg) {
                "--" => passthrough = true,
                "--no-graph" => no_graph = true,
                "-s" | "--summary" => show_summary = true,
                "-p" | "--patch" | "--git" => show_patch = true,
                "-r" | "--revisions" | "--revision" => {
                    revisions.push(flag_value(args, &mut i, "a revset")?);
                }
                "-n" | "--limit" => {
                    limit = Some(parse_limit(&flag_value(args, &mut i, "a count")?)?)
                }
                "-T" | "--template" => template = Some(flag_value(args, &mut i, "a template")?),
                s if s.starts_with('-') => {
                    return Err(tonic::Status::invalid_argument(format!(
                        "unsupported log flag {s:?}"
                    )));
                }
                _ => paths.push(arg.clone()),
            }
        }
        i += 1;
    }
    if revisions.is_empty() {
        revisions.push("all()".to_string());
    }
    let matcher = build_path_matcher(&paths)?;
    let commits = evaluate_union_commits(repo.as_ref(), workspace_name, &revisions).await?;

    let mut out = String::new();
    let mut resolved = Vec::new();
    let max_items = limit.unwrap_or(usize::MAX);
    for commit in commits {
        if resolved.len() >= max_items {
            break;
        }
        if !paths.is_empty() {
            let p_tree = commit
                .parent_tree(repo.index())
                .await
                .map_err(backend_err)?;
            let mut stream = p_tree.diff(&commit.tree(), matcher.as_ref());
            if stream.next().await.is_none() {
                continue;
            }
        }
        resolved.push(commit.id().hex());
        if let Some(ref tmpl) = template {
            render_simple_template(&mut out, tmpl, &commit);
        } else {
            let glyph = if no_graph {
                ""
            } else if commit.id() == wc_commit.id() {
                "@  "
            } else if commit.id() == repo.store().root_commit_id() {
                "◆  "
            } else {
                "○  "
            };
            let _ = writeln!(out, "{glyph}{}", format_commit_oneliner(repo, &commit));
        }
        if show_summary || show_patch {
            let p_tree = commit
                .parent_tree(repo.index())
                .await
                .map_err(backend_err)?;
            let mode = if show_patch {
                DiffFormatMode::GitUnified
            } else {
                DiffFormatMode::Summary
            };
            out.push_str(
                &render_tree_diff(repo, &p_tree, &commit.tree(), matcher.as_ref(), mode).await?,
            );
        }
    }
    Ok((out, 0, resolved))
}

fn render_simple_template(out: &mut String, tmpl: &str, commit: &Commit) {
    let change_id = encode_reverse_hex(commit.change_id().as_bytes());
    match tmpl.trim() {
        "commit_id" => out.push_str(&commit.id().hex()),
        "commit_id ++ \"\\n\"" => {
            let _ = writeln!(out, "{}", commit.id().hex());
        }
        "change_id" => out.push_str(&change_id),
        "change_id ++ \"\\n\"" => {
            let _ = writeln!(out, "{change_id}");
        }
        "description" => out.push_str(commit.description()),
        _ => {
            let rendered = tmpl
                .replace("\\n", "\n")
                .replace("commit_id", &commit.id().hex())
                .replace("change_id", &change_id)
                .replace("description", commit.description());
            out.push_str(&rendered);
            if !rendered.ends_with('\n') {
                out.push('\n');
            }
        }
    }
}

async fn query_show(
    repo: &Arc<ReadonlyRepo>,
    workspace_name: &WorkspaceName,
    args: &[String],
) -> Result<QueryOutput, tonic::Status> {
    let mut rev: Option<String> = None;
    let mut mode = DiffFormatMode::GitUnified;
    let mut no_patch = false;
    let mut i = 0;
    while i < args.len() {
        let arg = &args[i];
        match flag_name(arg) {
            "--name-only" => mode = DiffFormatMode::NameOnly,
            "-s" | "--summary" => mode = DiffFormatMode::Summary,
            "--stat" => mode = DiffFormatMode::Stat,
            "--git" => mode = DiffFormatMode::GitUnified,
            "--no-patch" => no_patch = true,
            "-r" | "--revision" | "--revisions" => {
                rev = Some(flag_value(args, &mut i, "a revision")?);
            }
            s if s.starts_with('-') => {
                return Err(tonic::Status::invalid_argument(format!(
                    "unsupported show flag {s:?}"
                )));
            }
            _ => {
                if rev.is_some() {
                    return Err(tonic::Status::invalid_argument(
                        "show accepts at most one revision argument",
                    ));
                }
                rev = Some(arg.clone());
            }
        }
        i += 1;
    }
    let commit =
        evaluate_single_commit(repo.as_ref(), workspace_name, rev.as_deref().unwrap_or("@"))
            .await?;

    let mut out = String::new();
    let _ = writeln!(out, "Commit ID: {}", commit.id().hex());
    let _ = writeln!(
        out,
        "Change ID: {}",
        encode_reverse_hex(commit.change_id().as_bytes())
    );
    let tree_hex = match commit.tree_ids().as_resolved() {
        Some(tid) => tid.hex(),
        None => commit
            .tree_ids()
            .iter()
            .map(|t| t.hex())
            .collect::<Vec<_>>()
            .join(","),
    };
    let _ = writeln!(out, "Tree ID:   {tree_hex}");
    let parents_hex: Vec<String> = commit.parent_ids().iter().map(|p| p.hex()).collect();
    let _ = writeln!(out, "Parents:   {}", parents_hex.join(" "));
    let bookmarks: Vec<&str> = repo
        .view()
        .local_bookmarks_for_commit(commit.id())
        .map(|(n, _)| n.as_str())
        .collect();
    if !bookmarks.is_empty() {
        let _ = writeln!(out, "Bookmarks: {}", bookmarks.join(" "));
    }
    let _ = writeln!(
        out,
        "Author   : {} <{}> ({})",
        commit.author().name,
        commit.author().email,
        format_timestamp(&commit.author().timestamp)
    );
    let _ = writeln!(
        out,
        "Committer: {} <{}> ({})",
        commit.committer().name,
        commit.committer().email,
        format_timestamp(&commit.committer().timestamp)
    );
    out.push('\n');
    if commit.description().is_empty() {
        let _ = writeln!(out, "    (no description set)");
    } else {
        for line in commit.description().lines() {
            let _ = writeln!(out, "    {line}");
        }
    }
    out.push('\n');
    if !no_patch {
        let p_tree = commit
            .parent_tree(repo.index())
            .await
            .map_err(backend_err)?;
        out.push_str(
            &render_tree_diff(repo, &p_tree, &commit.tree(), &EverythingMatcher, mode).await?,
        );
    }
    Ok((out, 0, vec![commit.id().hex()]))
}

async fn query_op_log(
    repo: &Arc<ReadonlyRepo>,
    args: &[String],
) -> Result<QueryOutput, tonic::Status> {
    let mut limit: Option<usize> = None;
    let mut no_graph = false;
    let mut i = 0;
    while i < args.len() {
        match flag_name(&args[i]) {
            "--no-graph" => no_graph = true,
            "-n" | "--limit" => limit = Some(parse_limit(&flag_value(args, &mut i, "a limit")?)?),
            s if s.starts_with('-') => {
                return Err(tonic::Status::invalid_argument(format!(
                    "unsupported op log flag {s:?}"
                )));
            }
            _ => {}
        }
        i += 1;
    }
    let max_ops = limit.unwrap_or(DEFAULT_LIST_LIMIT);
    let current_op_id = repo.op_id().clone();
    let mut stream = pin!(op_walk::walk_ancestors(std::slice::from_ref(
        repo.operation()
    )));
    let mut out = String::new();
    let mut count = 0usize;
    while let Some(op) = stream
        .try_next()
        .await
        .map_err(|e| tonic::Status::internal(format!("op walk error: {e}")))?
    {
        if count >= max_ops {
            break;
        }
        count += 1;
        let glyph = if no_graph {
            ""
        } else if *op.id() == current_op_id {
            "@  "
        } else {
            "○  "
        };
        let meta = op.metadata();
        let op_hex = op.id().hex();
        let actor = if meta.username.is_empty() && meta.hostname.is_empty() {
            "root".to_string()
        } else {
            format!("{}@{}", meta.username, meta.hostname)
        };
        let _ = writeln!(
            out,
            "{glyph}{} {actor} {}\n   {}",
            short(&op_hex, 12),
            format_timestamp(&meta.time.end),
            meta.description
        );
    }
    Ok((out, 0, Vec::new()))
}

async fn query_evolog(
    repo: &Arc<ReadonlyRepo>,
    workspace_name: &WorkspaceName,
    args: &[String],
) -> Result<QueryOutput, tonic::Status> {
    let mut rev: Option<String> = None;
    let mut limit: Option<usize> = None;
    let mut show_patch = false;
    let mut no_graph = false;
    let mut i = 0;
    while i < args.len() {
        let arg = &args[i];
        match flag_name(arg) {
            "-p" | "--patch" | "--git" => show_patch = true,
            "--no-graph" => no_graph = true,
            "-r" | "--revision" | "--revisions" => {
                rev = Some(flag_value(args, &mut i, "a revision")?);
            }
            "-n" | "--limit" => limit = Some(parse_limit(&flag_value(args, &mut i, "a limit")?)?),
            s if s.starts_with('-') => {
                return Err(tonic::Status::invalid_argument(format!(
                    "unsupported evolog flag {s:?}"
                )));
            }
            _ => rev = Some(arg.clone()),
        }
        i += 1;
    }
    let target =
        evaluate_single_commit(repo.as_ref(), workspace_name, rev.as_deref().unwrap_or("@"))
            .await?;
    let start_ids: Vec<CommitId> = vec![target.id().clone()];
    let mut stream = pin!(walk_predecessors(repo.as_ref(), &start_ids));
    let mut out = String::new();
    let mut resolved = Vec::new();
    let max_items = limit.unwrap_or(DEFAULT_LIST_LIMIT);
    while let Some(entry) = stream
        .try_next()
        .await
        .map_err(|e| tonic::Status::internal(format!("evolog error: {e}")))?
    {
        if resolved.len() >= max_items {
            break;
        }
        let glyph = if no_graph {
            ""
        } else if resolved.is_empty() {
            "@  "
        } else {
            "○  "
        };
        resolved.push(entry.commit.id().hex());
        let _ = writeln!(
            out,
            "{glyph}{}",
            format_commit_oneliner(repo, &entry.commit)
        );
        if let Some(op) = &entry.operation {
            let op_hex = op.id().hex();
            let _ = writeln!(
                out,
                "   -- operation {} {}",
                short(&op_hex, 12),
                op.metadata().description
            );
        }
        if show_patch {
            let p_tree = entry
                .commit
                .parent_tree(repo.index())
                .await
                .map_err(backend_err)?;
            out.push_str(
                &render_tree_diff(
                    repo,
                    &p_tree,
                    &entry.commit.tree(),
                    &EverythingMatcher,
                    DiffFormatMode::GitUnified,
                )
                .await?,
            );
        }
    }
    Ok((out, 0, resolved))
}

async fn query_resolve(
    repo: &Arc<ReadonlyRepo>,
    workspace_name: &WorkspaceName,
    args: &[String],
) -> Result<QueryOutput, tonic::Status> {
    let mut rev: Option<String> = None;
    let mut paths: Vec<String> = Vec::new();
    let mut i = 0;
    while i < args.len() {
        let arg = &args[i];
        match flag_name(arg) {
            "-l" | "--list" | "-q" | "--quiet" => {}
            "-r" | "--revision" => rev = Some(flag_value(args, &mut i, "a revision")?),
            s if s.starts_with('-') => {
                return Err(tonic::Status::invalid_argument(format!(
                    "unsupported non-interactive resolve flag {s:?}"
                )));
            }
            _ => paths.push(arg.clone()),
        }
        i += 1;
    }
    let commit =
        evaluate_single_commit(repo.as_ref(), workspace_name, rev.as_deref().unwrap_or("@"))
            .await?;
    let matcher = build_path_matcher(&paths)?;
    let tree = commit.tree();
    let mut out = String::new();
    let mut found = 0usize;
    let mut conflicts = tree.conflicts_matching(matcher.as_ref());
    while let Some((path, res)) = conflicts.next().await {
        let val = res.map_err(backend_err)?;
        found += 1;
        let _ = writeln!(
            out,
            "{:<32} {}-sided conflict",
            path.as_internal_file_string(),
            val.num_sides()
        );
    }
    if found == 0 {
        let _ = writeln!(out, "No conflicts found at this revision.");
    }
    Ok((out, 0, vec![commit.id().hex()]))
}
