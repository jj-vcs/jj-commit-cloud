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
use jj_server_lib::backend::commit_to_proto;

use crate::hash_utils::verify_or_compute_git_commit_hash;

/// Maximum UTF-8 byte length of a single path component, matching Spanner's
/// `TreeEntries.Name STRING(1024)` ceiling.
const MAX_REPO_PATH_COMPONENT_BYTES: usize = 1_024;

/// Validates a repository-relative slash-separated path and converts it to `RepoPathBuf`.
/// Rejects empty paths, paths exceeding [`jj_server_common::MAX_REPO_PATH_BYTES`] (4,096 bytes),
/// components exceeding 1,024 bytes, leading/trailing `/`, NUL bytes, `.` or `..` segments,
/// and `.jj`.
pub(crate) fn parse_safe_repo_path(path: &str) -> Result<RepoPathBuf, tonic::Status> {
    if path.is_empty() {
        return Err(tonic::Status::invalid_argument("path must not be empty"));
    }
    jj_server_common::validate_optional_repo_path(path)
        .map_err(|e| tonic::Status::invalid_argument(format!("invalid path: {e}")))?;
    for (idx, seg) in path.split('/').enumerate() {
        if seg.len() > MAX_REPO_PATH_COMPONENT_BYTES {
            return Err(tonic::Status::invalid_argument(format!(
                "path component length {} exceeds maximum of {MAX_REPO_PATH_COMPONENT_BYTES} bytes",
                seg.len()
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

/// Builds a `Matcher` from repository-relative paths (`EverythingMatcher` if empty or if `.`/`./`
/// is present after validating every entry, `PrefixMatcher` matching files and directory prefixes
/// otherwise).
pub(crate) fn build_path_matcher(paths: &[String]) -> Result<Box<dyn Matcher>, tonic::Status> {
    if paths.is_empty() {
        return Ok(Box::new(EverythingMatcher));
    }
    let mut repo_paths = Vec::with_capacity(paths.len());
    let mut match_all = false;
    for raw in paths {
        if raw.is_empty() {
            return Err(tonic::Status::invalid_argument("path must not be empty"));
        }
        if raw.starts_with('/') {
            return Err(tonic::Status::invalid_argument(format!(
                "invalid path {raw:?}: must not start with '/'"
            )));
        }
        if raw == "." || raw == "./" {
            match_all = true;
            continue;
        }
        let normalized = raw.strip_suffix('/').unwrap_or(raw);
        repo_paths.push(parse_safe_repo_path(normalized)?);
    }
    if match_all {
        return Ok(Box::new(EverythingMatcher));
    }
    Ok(Box::new(PrefixMatcher::new(&repo_paths)))
}

/// Maximum number of distinct full-length hex commit ID candidates scanned per RPC for
/// cross-repository foreign-commit indexing.
pub(crate) const MAX_FOREIGN_COMMIT_CANDIDATES: usize = 256;

/// Maximum total full-length hex commit ID token occurrences scanned per RPC (bounds CPU work
/// when adversarial inputs repeat identical 40-char hex tokens).
const MAX_FOREIGN_COMMIT_TOKENS_SCANNED: usize = 4_096;

/// Tracks distinct foreign-commit lookup candidates across one RPC (`Query` or `RunActions`).
#[derive(Debug)]
pub(crate) struct ForeignCommitScanBudget {
    seen: HashSet<CommitId>,
    max_candidates: usize,
    tokens_scanned: usize,
    max_tokens: usize,
}

impl Default for ForeignCommitScanBudget {
    fn default() -> Self {
        Self::new(
            MAX_FOREIGN_COMMIT_CANDIDATES,
            MAX_FOREIGN_COMMIT_TOKENS_SCANNED,
        )
    }
}

impl ForeignCommitScanBudget {
    pub(crate) fn new(max_candidates: usize, max_tokens: usize) -> Self {
        Self {
            seen: HashSet::new(),
            max_candidates,
            tokens_scanned: 0,
            max_tokens,
        }
    }
}

/// Indexes full-length hex commit IDs mentioned in `exprs` that already exist in the project's
/// shared storage (for example, commits authored in a sibling repository) so revsets and merges
/// can reference them. Enforces `budget`'s per-RPC cap on distinct candidates and total scanned
/// tokens, returning `INVALID_ARGUMENT` when exceeded. Returns `Ok(true)` when at least one
/// foreign commit was newly indexed.
pub(crate) async fn ensure_foreign_commits_indexed_with_budget<S: AsRef<str>>(
    mut_repo: &mut MutableRepo,
    exprs: &[S],
    budget: &mut ForeignCommitScanBudget,
) -> Result<bool, tonic::Status> {
    let id_len = mut_repo.store().commit_id_length();
    let expected_hex_len = id_len * 2;
    let mut to_index = Vec::new();
    let mut decode_buf = vec![0u8; id_len];
    for expr in exprs {
        for token in expr
            .as_ref()
            .split(|c: char| !c.is_ascii_hexdigit())
            .filter(|t| t.len() == expected_hex_len)
        {
            budget.tokens_scanned += 1;
            if budget.tokens_scanned > budget.max_tokens {
                return Err(tonic::Status::invalid_argument(format!(
                    "revset arguments exceed maximum of {} commit ID token references per request",
                    budget.max_tokens
                )));
            }
            if hex::decode_to_slice(token, &mut decode_buf).is_err() {
                continue;
            }
            let commit_id = CommitId::from_bytes(&decode_buf);
            if budget.seen.contains(&commit_id) {
                continue;
            }
            if budget.seen.len() >= budget.max_candidates {
                return Err(tonic::Status::invalid_argument(format!(
                    "revset arguments reference more than {} distinct commit IDs per request",
                    budget.max_candidates
                )));
            }
            budget.seen.insert(commit_id.clone());
            if mut_repo.index().has_id(&commit_id).await.unwrap_or(false) {
                continue;
            }
            match mut_repo.store().get_commit_async(&commit_id).await {
                Ok(commit) => to_index.push(commit),
                Err(jj_lib::backend::BackendError::ObjectNotFound { .. }) => {}
                Err(err) => {
                    return Err(super::engine::backend_status(
                        "load project commit for indexing",
                        err,
                    ));
                }
            }
        }
    }
    if !to_index.is_empty() {
        mut_repo
            .index_commits(&to_index)
            .await
            .map_err(|e| super::engine::backend_status("index project commits", e))?;
        return Ok(true);
    }
    Ok(false)
}

/// Convenience wrapper around [`ensure_foreign_commits_indexed_with_budget`] using a fresh
/// per-RPC [`ForeignCommitScanBudget`].
pub(crate) async fn ensure_foreign_commits_indexed<S: AsRef<str>>(
    mut_repo: &mut MutableRepo,
    exprs: &[S],
) -> Result<bool, tonic::Status> {
    let mut budget = ForeignCommitScanBudget::default();
    ensure_foreign_commits_indexed_with_budget(mut_repo, exprs, &mut budget).await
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
        current_time: jiff::ZonedDateTime::now(),
        default_ignored_remote: None,
        fileset_aliases_map: &fileset_aliases_map,
        extensions: &extensions,
        workspace: Some(workspace_ctx),
    };
    let mut diagnostics = RevsetDiagnostics::new();
    revset::parse(&mut diagnostics, trimmed, &context)
        .map_err(|e| tonic::Status::invalid_argument(format!("invalid revset {revset_str:?}: {e}")))
}

/// Translates a `RevsetResolutionError`, routing backend/storage/index failures through
/// `backend_status` before falling back to `INVALID_ARGUMENT` for user revset errors.
pub(crate) fn revset_resolution_status(
    label: &str,
    err: jj_lib::revset::RevsetResolutionError,
) -> tonic::Status {
    match err {
        jj_lib::revset::RevsetResolutionError::Backend(be) => {
            super::engine::backend_status(&format!("resolve revset {label:?}"), be)
        }
        other @ jj_lib::revset::RevsetResolutionError::Other(_) => {
            let ctx = format!("resolve revset {label:?}");
            if let Some(status) = super::engine::try_backend_status(&ctx, &other) {
                return status;
            }
            if super::engine::is_storage_or_index_error(&other) {
                return super::engine::backend_status(&ctx, other);
            }
            tonic::Status::invalid_argument(crate::resilience::sanitize_grpc_error_message(
                &format!("failed to resolve revset {label:?}: {other}"),
            ))
        }
        other => tonic::Status::invalid_argument(crate::resilience::sanitize_grpc_error_message(
            &format!("failed to resolve revset {label:?}: {other}"),
        )),
    }
}

/// Translates a `RevsetEvaluationError`, routing backend/storage/index failures through
/// `backend_status` before falling back to `INVALID_ARGUMENT` for user revset errors.
pub(crate) fn revset_evaluation_status(
    label: &str,
    err: jj_lib::revset::RevsetEvaluationError,
) -> tonic::Status {
    match err {
        jj_lib::revset::RevsetEvaluationError::Backend(be) => {
            super::engine::backend_status(&format!("evaluate revset {label:?}"), be)
        }
        other @ jj_lib::revset::RevsetEvaluationError::Other(_) => {
            let ctx = format!("evaluate revset {label:?}");
            if let Some(status) = super::engine::try_backend_status(&ctx, &other) {
                return status;
            }
            if super::engine::is_storage_or_index_error(&other) {
                return super::engine::backend_status(&ctx, other);
            }
            tonic::Status::invalid_argument(crate::resilience::sanitize_grpc_error_message(
                &format!("failed to evaluate revset {label:?}: {other}"),
            ))
        }
    }
}

async fn evaluate_expression_bounded(
    repo: &dyn Repo,
    expr: Arc<UserRevsetExpression>,
    label: &str,
    max_items: Option<usize>,
) -> Result<Vec<Commit>, tonic::Status> {
    use futures::StreamExt as _;

    let extensions = RevsetExtensions::default();
    let symbol_resolver = SymbolResolver::new(repo, extensions.symbol_resolvers());
    let resolved = expr
        .resolve_user_expression(repo, &symbol_resolver)
        .await
        .map_err(|e| revset_resolution_status(label, e))?;
    let revset = resolved
        .evaluate()
        .map_err(|e| revset_evaluation_status(label, e))?;
    let stream = revset.stream().commits(repo.store());
    match max_items {
        Some(cap) => stream
            .take(cap)
            .try_collect()
            .await
            .map_err(|e| revset_evaluation_status(label, e)),
        None => stream
            .try_collect()
            .await
            .map_err(|e| revset_evaluation_status(label, e)),
    }
}

async fn evaluate_expression(
    repo: &dyn Repo,
    expr: Arc<UserRevsetExpression>,
    label: &str,
) -> Result<Vec<Commit>, tonic::Status> {
    evaluate_expression_bounded(repo, expr, label, None).await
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

/// Evaluates a revset expression to at most `max_items` commits in reverse topological order.
pub(crate) async fn evaluate_commits_bounded(
    repo: &dyn Repo,
    workspace_name: &WorkspaceName,
    revset_str: &str,
    max_items: usize,
) -> Result<Vec<Commit>, tonic::Status> {
    let user_email = repo.base_repo().settings().user_email().to_owned();
    let expr = parse_revset_expr(revset_str, workspace_name, &user_email)?;
    evaluate_expression_bounded(repo, expr, revset_str, Some(max_items)).await
}

/// Unions revset expressions and evaluates them once, so the returned commits are deduplicated
/// and in reverse topological order (as `move_commits` requires).
pub(crate) async fn evaluate_union_commits<S: AsRef<str>>(
    repo: &dyn Repo,
    workspace_name: &WorkspaceName,
    exprs: &[S],
) -> Result<Vec<Commit>, tonic::Status> {
    evaluate_union_commits_bounded(repo, workspace_name, exprs, None).await
}

/// Like [`evaluate_union_commits`], stopping stream collection after `max_items` commits.
pub(crate) async fn evaluate_union_commits_bounded<S: AsRef<str>>(
    repo: &dyn Repo,
    workspace_name: &WorkspaceName,
    exprs: &[S],
    max_items: Option<usize>,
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
    evaluate_expression_bounded(repo, union_expr, "union", max_items).await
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
    let mut commits = evaluate_commits_bounded(repo, workspace_name, revset_str, 2).await?;
    match commits.len() {
        1 => Ok(commits.pop().expect("length checked")),
        0 => Err(tonic::Status::invalid_argument(format!(
            "revset {revset_str:?} resolved to 0 commits"
        ))),
        _ => Err(tonic::Status::invalid_argument(format!(
            "revset {revset_str:?} resolved to more than 1 commit (expected 1)"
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
        .map_err(|e| super::engine::backend_status("write commit", e))
}
