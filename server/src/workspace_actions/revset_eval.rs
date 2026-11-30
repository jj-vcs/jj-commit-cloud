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

//! Revset parsing, cross-repository commit indexing, path matchers, and collision-free commit
//! writing for the thin-client services.

use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::Arc;

use cc_lib::cc_backend::commit_to_proto;
use futures::TryStreamExt as _;
use jj_lib::backend::{Commit as BackendCommit, CommitId, MillisSinceEpoch};
use jj_lib::commit::Commit;
use jj_lib::commit_builder::DetachedCommitBuilder;
use jj_lib::fileset::FilesetAliasesMap;
use jj_lib::matchers::{EverythingMatcher, Matcher, PrefixMatcher};
use jj_lib::ref_name::WorkspaceName;
use jj_lib::repo::{MutableRepo, Repo};
use jj_lib::repo_path::RepoPathBuf;
use jj_lib::revset::{
    self, RevsetAliasesMap, RevsetDiagnostics, RevsetExpression, RevsetExtensions,
    RevsetParseContext, RevsetStreamExt as _, RevsetWorkspaceContext, SymbolResolver,
    UserRevsetExpression,
};
use jj_lib::ui_path::RepoPathUiConverter;

use crate::hash_utils::verify_or_compute_git_commit_hash;

/// Validates a repository-relative slash-separated path and converts it to `RepoPathBuf`.
/// Rejects empty paths, leading/trailing `/`, NUL bytes, `.` or `..` segments, and `.jj`.
pub(crate) fn parse_safe_repo_path(path: &str) -> Result<RepoPathBuf, tonic::Status> {
    if path.is_empty() {
        return Err(tonic::Status::invalid_argument("path must not be empty"));
    }
    if path.starts_with('/') || path.ends_with('/') {
        return Err(tonic::Status::invalid_argument(format!(
            "invalid path {path:?}: must not start or end with '/'"
        )));
    }
    if path.contains('\0') {
        return Err(tonic::Status::invalid_argument(format!(
            "invalid path {path:?}: must not contain NUL byte"
        )));
    }
    for (idx, seg) in path.split('/').enumerate() {
        if seg.is_empty() || seg == "." || seg == ".." {
            return Err(tonic::Status::invalid_argument(format!(
                "invalid path segment {seg:?} in {path:?}"
            )));
        }
        if idx == 0 && seg == ".jj" {
            return Err(tonic::Status::invalid_argument(format!(
                "invalid path {path:?}: '.jj' paths are reserved"
            )));
        }
    }
    RepoPathBuf::from_internal_string(path).map_err(|e| {
        tonic::Status::invalid_argument(format!("invalid repository path {path:?}: {e}"))
    })
}

/// Builds a `Matcher` from repository-relative paths (`EverythingMatcher` if empty,
/// `PrefixMatcher` matching files and directory prefixes otherwise).
pub(crate) fn build_path_matcher(paths: &[String]) -> Result<Box<dyn Matcher>, tonic::Status> {
    if paths.is_empty() {
        return Ok(Box::new(EverythingMatcher));
    }
    let mut repo_paths = Vec::with_capacity(paths.len());
    for raw in paths {
        let trimmed = raw.trim_end_matches('/');
        if trimmed.is_empty() || trimmed == "." {
            return Ok(Box::new(EverythingMatcher));
        }
        repo_paths.push(parse_safe_repo_path(trimmed)?);
    }
    Ok(Box::new(PrefixMatcher::new(&repo_paths)))
}

/// Indexes full-length hex commit IDs mentioned in `exprs` that already exist in the project's
/// shared storage (for example, commits authored in a sibling repository) so revsets and merges
/// can reference them.
pub(crate) async fn ensure_foreign_commits_indexed<S: AsRef<str>>(
    mut_repo: &mut MutableRepo,
    exprs: &[S],
) -> Result<(), tonic::Status> {
    let expected_hex_len = mut_repo.store().commit_id_length() * 2;
    let mut seen = HashSet::new();
    let mut to_index = Vec::new();
    for expr in exprs {
        for token in expr
            .as_ref()
            .split(|c: char| !c.is_ascii_hexdigit())
            .filter(|t| t.len() == expected_hex_len)
        {
            let hex_str = token.to_ascii_lowercase();
            if !seen.insert(hex_str.clone()) {
                continue;
            }
            let Ok(bytes) = hex::decode(&hex_str) else {
                continue;
            };
            let commit_id = CommitId::from_bytes(&bytes);
            if mut_repo.index().has_id(&commit_id).await.unwrap_or(false) {
                continue;
            }
            if let Ok(commit) = mut_repo.store().get_commit_async(&commit_id).await {
                to_index.push(commit);
            }
        }
    }
    if !to_index.is_empty() {
        mut_repo.index_commits(&to_index).await.map_err(|e| {
            tonic::Status::internal(format!("failed to index project commits: {e}"))
        })?;
    }
    Ok(())
}

fn parse_revset_expr(
    revset_str: &str,
    workspace_name: &WorkspaceName,
    user_email: &str,
) -> Result<Arc<UserRevsetExpression>, tonic::Status> {
    let trimmed = revset_str.trim();
    if trimmed.is_empty() {
        return Err(tonic::Status::invalid_argument(
            "revset expression must not be empty",
        ));
    }
    let path_converter = RepoPathUiConverter::Fs {
        cwd: PathBuf::from("/"),
        base: PathBuf::from("/"),
    };
    let workspace_ctx = RevsetWorkspaceContext {
        path_converter: &path_converter,
        workspace_name,
    };
    let aliases_map = RevsetAliasesMap::new();
    let fileset_aliases_map = FilesetAliasesMap::new();
    let extensions = RevsetExtensions::default();
    let context = RevsetParseContext {
        aliases_map: &aliases_map,
        local_variables: HashMap::new(),
        user_email,
        current_time: jiff::Zoned::now(),
        default_ignored_remote: None,
        fileset_aliases_map: &fileset_aliases_map,
        extensions: &extensions,
        workspace: Some(workspace_ctx),
    };
    let mut diagnostics = RevsetDiagnostics::new();
    revset::parse(&mut diagnostics, trimmed, &context)
        .map_err(|e| tonic::Status::invalid_argument(format!("invalid revset {revset_str:?}: {e}")))
}

async fn evaluate_expression(
    repo: &dyn Repo,
    expr: Arc<UserRevsetExpression>,
    label: &str,
) -> Result<Vec<Commit>, tonic::Status> {
    let extensions = RevsetExtensions::default();
    let symbol_resolver = SymbolResolver::new(repo, extensions.symbol_resolvers());
    let resolved = expr
        .resolve_user_expression(repo, &symbol_resolver)
        .map_err(|e| {
            tonic::Status::invalid_argument(format!("failed to resolve revset {label:?}: {e}"))
        })?;
    let revset = resolved.evaluate().map_err(|e| {
        tonic::Status::invalid_argument(format!("failed to evaluate revset {label:?}: {e}"))
    })?;
    revset
        .stream()
        .commits(repo.store())
        .try_collect()
        .await
        .map_err(|e| tonic::Status::internal(format!("revset commit load error: {e}")))
}

/// Evaluates a revset expression to commits in reverse topological order.
pub(crate) async fn evaluate_commits(
    repo: &dyn Repo,
    workspace_name: &WorkspaceName,
    revset_str: &str,
) -> Result<Vec<Commit>, tonic::Status> {
    let user_email = repo.base_repo().settings().user_email().to_owned();
    let expr = parse_revset_expr(revset_str, workspace_name, &user_email)?;
    evaluate_expression(repo, expr, revset_str).await
}

/// Unions revset expressions and evaluates them once, so the returned commits are deduplicated
/// and in reverse topological order (as `move_commits` requires).
pub(crate) async fn evaluate_union_commits<S: AsRef<str>>(
    repo: &dyn Repo,
    workspace_name: &WorkspaceName,
    exprs: &[S],
) -> Result<Vec<Commit>, tonic::Status> {
    if exprs.is_empty() {
        return Ok(Vec::new());
    }
    let user_email = repo.base_repo().settings().user_email().to_owned();
    let mut parsed = Vec::with_capacity(exprs.len());
    for expr in exprs {
        parsed.push(parse_revset_expr(
            expr.as_ref(),
            workspace_name,
            &user_email,
        )?);
    }
    let union_expr = RevsetExpression::union_all(&parsed);
    evaluate_expression(repo, union_expr, "union").await
}

/// Evaluates revsets preserving argument order (for ordered parent lists in `new` and
/// `merge`), deduplicating repeated commits.
pub(crate) async fn evaluate_ordered_commits<S: AsRef<str>>(
    repo: &dyn Repo,
    workspace_name: &WorkspaceName,
    exprs: &[S],
) -> Result<Vec<Commit>, tonic::Status> {
    let mut out = Vec::new();
    let mut seen = HashSet::new();
    for expr in exprs {
        let commits = evaluate_commits(repo, workspace_name, expr.as_ref()).await?;
        if commits.is_empty() {
            return Err(tonic::Status::invalid_argument(format!(
                "revset {:?} resolved to 0 commits",
                expr.as_ref()
            )));
        }
        for c in commits {
            if seen.insert(c.id().clone()) {
                out.push(c);
            }
        }
    }
    Ok(out)
}

/// Evaluates a revset expression expecting exactly one commit.
pub(crate) async fn evaluate_single_commit(
    repo: &dyn Repo,
    workspace_name: &WorkspaceName,
    revset_str: &str,
) -> Result<Commit, tonic::Status> {
    let mut commits = evaluate_commits(repo, workspace_name, revset_str).await?;
    match commits.len() {
        1 => Ok(commits.pop().expect("length checked")),
        0 => Err(tonic::Status::invalid_argument(format!(
            "revset {revset_str:?} resolved to 0 commits"
        ))),
        n => Err(tonic::Status::invalid_argument(format!(
            "revset {revset_str:?} resolved to {n} commits (expected 1)"
        ))),
    }
}

/// Evaluates a revset expression expecting a single non-root commit.
pub(crate) async fn evaluate_single_rewritable_commit(
    repo: &dyn Repo,
    workspace_name: &WorkspaceName,
    revset_str: &str,
) -> Result<Commit, tonic::Status> {
    let commit = evaluate_single_commit(repo, workspace_name, revset_str).await?;
    if commit.id() == repo.store().root_commit_id() {
        return Err(tonic::Status::invalid_argument(
            "cannot rewrite or edit the root commit",
        ));
    }
    Ok(commit)
}

/// Evaluates revset expressions in reverse topological order and rejects the root commit.
pub(crate) async fn evaluate_rewritable_commits<S: AsRef<str>>(
    repo: &dyn Repo,
    workspace_name: &WorkspaceName,
    exprs: &[S],
) -> Result<Vec<Commit>, tonic::Status> {
    let commits = evaluate_union_commits(repo, workspace_name, exprs).await?;
    if commits.is_empty() {
        return Err(tonic::Status::invalid_argument(
            "revset resolved to 0 commits",
        ));
    }
    let root_id = repo.store().root_commit_id();
    if commits.iter().any(|c| c.id() == root_id) {
        return Err(tonic::Status::invalid_argument(
            "cannot rewrite or abandon the root commit",
        ));
    }
    Ok(commits)
}

/// Writes `builder`, bumping the committer timestamp by whole seconds when the Git SHA-1
/// commit ID it would get is already indexed. Git timestamps have one-second resolution, so a
/// rewrite A -> B -> A within one second would otherwise resurrect an existing commit ID and
/// record it as its own predecessor.
pub(crate) async fn write_commit_dedup(
    mut_repo: &mut MutableRepo,
    mut builder: DetachedCommitBuilder,
) -> Result<Commit, tonic::Status> {
    for _ in 0..64 {
        let candidate = BackendCommit {
            parents: builder.parents().to_vec(),
            predecessors: builder.predecessors().to_vec(),
            root_tree: builder.tree_ids().clone(),
            conflict_labels: builder.tree().labels().as_merge().clone(),
            change_id: builder.change_id().clone(),
            description: builder.description().to_string(),
            author: builder.author().clone(),
            committer: builder.committer().clone(),
            secure_sig: None,
        };
        let mut proto = commit_to_proto(&candidate);
        let Ok(candidate_id) = verify_or_compute_git_commit_hash(&mut proto) else {
            break;
        };
        let candidate_id = CommitId::from_bytes(&candidate_id);
        if !mut_repo
            .index()
            .has_id(&candidate_id)
            .await
            .unwrap_or(false)
        {
            break;
        }
        let mut bumped = builder.committer().clone();
        let next_sec_ms = (bumped.timestamp.timestamp.0.div_euclid(1000) + 1) * 1000;
        bumped.timestamp.timestamp = MillisSinceEpoch(next_sec_ms);
        builder.set_committer(bumped);
    }
    builder
        .write(mut_repo)
        .await
        .map_err(|e| tonic::Status::internal(format!("failed to write commit: {e}")))
}
