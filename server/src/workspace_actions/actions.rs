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

//! Typed server-side `jj_lib` actions (`new`, `commit`, `describe`, `edit`, `rebase`,
//! `squash`, `abandon`, `restore`, `bookmark set`, `merge`) executed inside one transaction.

use std::collections::HashSet;
use std::fmt::Write as _;

use futures::TryStreamExt as _;
use jj_lib::backend::{BackendError, CommitId};
use jj_lib::commit::{Commit, conflict_label_for_commits, merge_commit_trees};
use jj_lib::hex_util::encode_reverse_hex;
use jj_lib::merged_tree::MergedTree;
use jj_lib::object_id::ObjectId as _;
use jj_lib::op_store::RefTarget;
use jj_lib::ref_name::{RefName, WorkspaceName};
use jj_lib::repo::{MutableRepo, Repo as _};
use jj_lib::revset::{RevsetExpression, RevsetStreamExt as _};
use jj_lib::rewrite::{
    CommitWithSelection, EmptyBehavior, MoveCommitsLocation, MoveCommitsTarget, RebaseOptions,
    RebasedCommit, RewriteRefsOptions, move_commits, restore_tree, squash_commits,
};
use jj_lib::transaction::Transaction;
use jj_server_common::v1::{
    AbandonAction, Action, BookmarkSetAction, CommitAction, DescribeAction, EditAction,
    MergeAction, NewAction, RebaseAction, RestoreAction, SquashAction, action,
};

use super::revset_eval::{
    ForeignCommitScanBudget, build_path_matcher, ensure_foreign_commits_indexed_with_budget,
    evaluate_ordered_commits, evaluate_rewritable_commits, evaluate_single_commit,
    evaluate_single_rewritable_commit, revset_evaluation_status, write_commit_dedup,
};

/// Accumulates output text and commit provenance across the ordered actions of one
/// `RunActions` call.
#[derive(Debug, Default)]
pub(crate) struct ActionBatchOutcome {
    pub output: String,
    pub created_commit_id: Option<CommitId>,
    pub touched_commit_ids: Vec<CommitId>,
    touched_seen: HashSet<CommitId>,
    pub tx_descriptions: Vec<String>,
    pub foreign_commit_scan_budget: ForeignCommitScanBudget,
}

impl ActionBatchOutcome {
    pub fn record_touched(&mut self, id: &CommitId) {
        if self.touched_seen.insert(id.clone()) {
            self.touched_commit_ids.push(id.clone());
        }
    }

    pub fn push_tx_desc(&mut self, desc: impl Into<String>) {
        self.tx_descriptions.push(desc.into());
    }
}

fn backend_to_status(err: BackendError) -> tonic::Status {
    super::engine::backend_status("jj backend error", err)
}

fn reject_root_in_multi_parents(
    parents: &[Commit],
    root_id: &CommitId,
) -> Result<(), tonic::Status> {
    if parents.len() > 1 && parents.iter().any(|p| p.id() == root_id) {
        return Err(tonic::Status::invalid_argument(
            "root commit cannot be combined with other parents",
        ));
    }
    Ok(())
}

fn validate_bookmark_name<'a>(raw: &'a str, field: &str) -> Result<&'a str, tonic::Status> {
    let name = raw.trim();
    if name.is_empty() || name.len() > 256 || raw.chars().any(char::is_control) {
        return Err(tonic::Status::invalid_argument(format!(
            "{field} must be 1..=256 bytes without control characters"
        )));
    }
    Ok(name)
}

fn short_hex(id: &CommitId, len: usize) -> String {
    let h = id.hex();
    h[..h.len().min(len)].to_string()
}

pub(crate) fn short_commit_label(commit: &Commit) -> String {
    let rev_hex = encode_reverse_hex(commit.change_id().as_bytes());
    let short_change = &rev_hex[..rev_hex.len().min(8)];
    let first_line = commit
        .description()
        .lines()
        .next()
        .unwrap_or("(empty description set)");
    format!("{short_change} {} {first_line}", short_hex(commit.id(), 8))
}

/// Returns `@` for `workspace_name`, creating a new empty commit on the root when the
/// workspace has none (for example, after `abandon @`).
pub(crate) async fn get_or_create_wc_commit(
    mut_repo: &mut MutableRepo,
    workspace_name: &WorkspaceName,
    outcome: &mut ActionBatchOutcome,
) -> Result<Commit, tonic::Status> {
    if let Some(wc_id) = mut_repo.view().get_wc_commit_id(workspace_name).cloned() {
        return mut_repo
            .store()
            .get_commit_async(&wc_id)
            .await
            .map_err(backend_to_status);
    }
    let root_id = mut_repo.store().root_commit_id().clone();
    let root_commit = mut_repo
        .store()
        .get_commit_async(&root_id)
        .await
        .map_err(backend_to_status)?;
    let builder = mut_repo
        .new_commit(vec![root_id], root_commit.tree())
        .detach();
    let wc = write_commit_dedup(mut_repo, builder).await?;
    outcome.record_touched(wc.id());
    mut_repo
        .edit(workspace_name.to_owned(), &wc)
        .await
        .map_err(|e| super::engine::backend_status("set working copy commit", e))?;
    Ok(wc)
}

async fn rebase_descendants_tracking(
    mut_repo: &mut MutableRepo,
    options: &RebaseOptions,
    outcome: &mut ActionBatchOutcome,
) -> Result<usize, tonic::Status> {
    let mut rebased_ids = Vec::new();
    let mut count = 0usize;
    mut_repo
        .rebase_descendants_with_options(&RevsetExpression::none(), options, |_old, rebased| {
            count += 1;
            if let RebasedCommit::Rewritten(c) = rebased {
                rebased_ids.push(c.id().clone());
            }
        })
        .await
        .map_err(backend_to_status)?;
    for id in rebased_ids {
        outcome.record_touched(&id);
    }
    Ok(count)
}

/// Executes one typed `Action` against `tx` in `workspace_name`.
pub(crate) async fn execute_action(
    tx: &mut Transaction,
    workspace_name: &WorkspaceName,
    act: &Action,
    outcome: &mut ActionBatchOutcome,
) -> Result<(), tonic::Status> {
    let variant = act
        .action
        .as_ref()
        .ok_or_else(|| tonic::Status::invalid_argument("Action.action oneof must be set"))?;
    match variant {
        action::Action::New(a) => run_new(tx, workspace_name, a, outcome).await,
        action::Action::Commit(a) => run_commit(tx, workspace_name, a, outcome).await,
        action::Action::Describe(a) => run_describe(tx, workspace_name, a, outcome).await,
        action::Action::Edit(a) => run_edit(tx, workspace_name, a, outcome).await,
        action::Action::Rebase(a) => run_rebase(tx, workspace_name, a, outcome).await,
        action::Action::Squash(a) => run_squash(tx, workspace_name, a, outcome).await,
        action::Action::Abandon(a) => run_abandon(tx, workspace_name, a, outcome).await,
        action::Action::Restore(a) => run_restore(tx, workspace_name, a, outcome).await,
        action::Action::BookmarkSet(a) => run_bookmark_set(tx, workspace_name, a, outcome).await,
        action::Action::Merge(a) => run_merge(tx, workspace_name, a, outcome).await,
    }
}

async fn run_new(
    tx: &mut Transaction,
    workspace_name: &WorkspaceName,
    act: &NewAction,
    outcome: &mut ActionBatchOutcome,
) -> Result<(), tonic::Status> {
    let parent_exprs: Vec<&str> = if act.parent_revisions.is_empty() {
        vec!["@"]
    } else {
        act.parent_revisions.iter().map(String::as_str).collect()
    };
    ensure_foreign_commits_indexed_with_budget(
        tx.repo_mut(),
        &parent_exprs,
        &mut outcome.foreign_commit_scan_budget,
    )
    .await?;
    let parent_commits =
        evaluate_ordered_commits(tx.repo_mut(), workspace_name, &parent_exprs).await?;
    reject_root_in_multi_parents(&parent_commits, tx.repo().store().root_commit_id())?;
    let parent_ids: Vec<CommitId> = parent_commits.iter().map(|c| c.id().clone()).collect();

    let merged_tree = merge_commit_trees(tx.repo().store(), tx.repo().index(), &parent_commits)
        .await
        .map_err(backend_to_status)?;
    let builder = tx
        .repo_mut()
        .new_commit(parent_ids.clone(), merged_tree)
        .set_description(&act.message)
        .detach();
    let new_commit = write_commit_dedup(tx.repo_mut(), builder).await?;
    outcome.record_touched(new_commit.id());
    if act.no_edit {
        if outcome.created_commit_id.is_none() {
            outcome.created_commit_id = Some(new_commit.id().clone());
        }
    } else {
        tx.repo_mut()
            .edit(workspace_name.to_owned(), &new_commit)
            .await
            .map_err(|e| super::engine::backend_status("edit new commit", e))?;
    }
    let rebased =
        rebase_descendants_tracking(tx.repo_mut(), &RebaseOptions::default(), outcome).await?;
    get_or_create_wc_commit(tx.repo_mut(), workspace_name, outcome).await?;

    let parents_desc: Vec<String> = parent_ids.iter().map(|id| short_hex(id, 8)).collect();
    outcome.push_tx_desc(format!(
        "new empty commit (parents: {})",
        parents_desc.join(", ")
    ));
    let _ = writeln!(
        outcome.output,
        "Created new commit {}",
        short_commit_label(&new_commit)
    );
    if rebased > 0 {
        let _ = writeln!(outcome.output, "Rebased {rebased} descendant commits");
    }
    Ok(())
}

async fn run_commit(
    tx: &mut Transaction,
    workspace_name: &WorkspaceName,
    act: &CommitAction,
    outcome: &mut ActionBatchOutcome,
) -> Result<(), tonic::Status> {
    let wc_commit = get_or_create_wc_commit(tx.repo_mut(), workspace_name, outcome).await?;
    let matcher = build_path_matcher(&act.paths)?;
    let wc_tree = wc_commit.tree();
    let selected_tree = if act.paths.is_empty() {
        wc_tree.clone()
    } else {
        let parent_commits = wc_commit.parents().await.map_err(backend_to_status)?;
        let parent_tree = wc_commit
            .parent_tree(tx.repo().index())
            .await
            .map_err(backend_to_status)?;
        restore_tree(
            &wc_tree,
            &parent_tree,
            wc_commit.conflict_label(),
            conflict_label_for_commits(&parent_commits),
            matcher.as_ref(),
        )
        .await
        .map_err(backend_to_status)?
    };
    finalize_commit_trees(
        tx,
        workspace_name,
        &wc_commit,
        wc_tree,
        selected_tree,
        &act.message,
        outcome,
    )
    .await
}

/// Runs `commit` against an already snapshotted `@` tree without first rewriting `@`, saving
/// one commit write on the hot `snapshot + commit` path.
pub(crate) async fn run_commit_with_snapshotted_tree(
    tx: &mut Transaction,
    workspace_name: &WorkspaceName,
    wc_commit: &Commit,
    snapshotted_tree: MergedTree,
    message: &str,
    outcome: &mut ActionBatchOutcome,
) -> Result<(), tonic::Status> {
    finalize_commit_trees(
        tx,
        workspace_name,
        wc_commit,
        snapshotted_tree.clone(),
        snapshotted_tree,
        message,
        outcome,
    )
    .await
}

async fn finalize_commit_trees(
    tx: &mut Transaction,
    workspace_name: &WorkspaceName,
    wc_commit: &Commit,
    wc_tree: MergedTree,
    selected_tree: MergedTree,
    message: &str,
    outcome: &mut ActionBatchOutcome,
) -> Result<(), tonic::Status> {
    let finalized_commit = if selected_tree.tree_ids_and_labels()
        == wc_commit.tree().tree_ids_and_labels()
        && wc_commit.description() == message
    {
        wc_commit.clone()
    } else {
        let builder = tx
            .repo_mut()
            .rewrite_commit(wc_commit)
            .await
            .set_tree(selected_tree)
            .set_description(message)
            .detach();
        write_commit_dedup(tx.repo_mut(), builder).await?
    };
    outcome.record_touched(finalized_commit.id());
    outcome.created_commit_id = Some(finalized_commit.id().clone());

    let new_wc_builder = tx
        .repo_mut()
        .new_commit(vec![finalized_commit.id().clone()], wc_tree)
        .detach();
    let new_wc = write_commit_dedup(tx.repo_mut(), new_wc_builder).await?;
    outcome.record_touched(new_wc.id());

    tx.repo_mut()
        .set_wc_commit(workspace_name.to_owned(), new_wc.id().clone())
        .map_err(|e| super::engine::backend_status("set working copy commit", e))?;
    let rebased =
        rebase_descendants_tracking(tx.repo_mut(), &RebaseOptions::default(), outcome).await?;

    outcome.push_tx_desc(format!("commit {}", finalized_commit.id().hex()));
    let _ = writeln!(
        outcome.output,
        "Working copy  (@) : {}\nParent commit (@-): {}",
        short_commit_label(&new_wc),
        short_commit_label(&finalized_commit)
    );
    if rebased > 0 {
        let _ = writeln!(outcome.output, "Rebased {rebased} descendant commits");
    }
    Ok(())
}

async fn run_describe(
    tx: &mut Transaction,
    workspace_name: &WorkspaceName,
    act: &DescribeAction,
    outcome: &mut ActionBatchOutcome,
) -> Result<(), tonic::Status> {
    let rev = if act.revision.is_empty() {
        "@"
    } else {
        act.revision.as_str()
    };
    ensure_foreign_commits_indexed_with_budget(
        tx.repo_mut(),
        &[rev],
        &mut outcome.foreign_commit_scan_budget,
    )
    .await?;
    let target = evaluate_single_rewritable_commit(tx.repo_mut(), workspace_name, rev).await?;
    if target.description() == act.message {
        let _ = writeln!(
            outcome.output,
            "Commit {} already has the requested description",
            short_commit_label(&target)
        );
        return Ok(());
    }
    let builder = tx
        .repo_mut()
        .rewrite_commit(&target)
        .await
        .set_description(&act.message)
        .detach();
    let rewritten = write_commit_dedup(tx.repo_mut(), builder).await?;
    outcome.record_touched(rewritten.id());
    let rebased =
        rebase_descendants_tracking(tx.repo_mut(), &RebaseOptions::default(), outcome).await?;
    get_or_create_wc_commit(tx.repo_mut(), workspace_name, outcome).await?;

    outcome.push_tx_desc(format!("describe commit {}", rewritten.id().hex()));
    let _ = writeln!(
        outcome.output,
        "Working copy / described commit: {}",
        short_commit_label(&rewritten)
    );
    if rebased > 0 {
        let _ = writeln!(outcome.output, "Rebased {rebased} descendant commits");
    }
    Ok(())
}

async fn run_edit(
    tx: &mut Transaction,
    workspace_name: &WorkspaceName,
    act: &EditAction,
    outcome: &mut ActionBatchOutcome,
) -> Result<(), tonic::Status> {
    if act.revision.trim().is_empty() {
        return Err(tonic::Status::invalid_argument(
            "EditAction.revision must not be empty",
        ));
    }
    ensure_foreign_commits_indexed_with_budget(
        tx.repo_mut(),
        &[act.revision.as_str()],
        &mut outcome.foreign_commit_scan_budget,
    )
    .await?;
    let commit =
        evaluate_single_rewritable_commit(tx.repo_mut(), workspace_name, &act.revision).await?;
    let current_wc_id = tx.repo().view().get_wc_commit_id(workspace_name).cloned();
    if current_wc_id.as_ref() != Some(commit.id()) {
        tx.repo_mut()
            .edit(workspace_name.to_owned(), &commit)
            .await
            .map_err(|e| super::engine::backend_status("edit commit", e))?;
        rebase_descendants_tracking(tx.repo_mut(), &RebaseOptions::default(), outcome).await?;
        get_or_create_wc_commit(tx.repo_mut(), workspace_name, outcome).await?;
    }
    outcome.push_tx_desc(format!("edit commit {}", commit.id().hex()));
    let _ = writeln!(
        outcome.output,
        "Working copy  (@) : {}",
        short_commit_label(&commit)
    );
    Ok(())
}

async fn compute_rebase_destination(
    tx: &mut Transaction,
    workspace_name: &WorkspaceName,
    act: &RebaseAction,
    scan_budget: &mut ForeignCommitScanBudget,
) -> Result<(Vec<Commit>, Vec<Commit>, bool), tonic::Status> {
    let has_dest = !act.destinations.is_empty();
    let has_insertion = !act.insert_after.is_empty() || !act.insert_before.is_empty();
    if has_dest && has_insertion {
        return Err(tonic::Status::invalid_argument(
            "RebaseAction cannot combine destinations with insert_after/insert_before",
        ));
    }
    if !has_dest && !has_insertion {
        return Err(tonic::Status::invalid_argument(
            "RebaseAction requires destinations, insert_after, or insert_before",
        ));
    }
    let (new_parents, new_children, is_direct_dest) = if has_dest {
        ensure_foreign_commits_indexed_with_budget(tx.repo_mut(), &act.destinations, scan_budget)
            .await?;
        let dest_commits =
            evaluate_ordered_commits(tx.repo_mut(), workspace_name, &act.destinations).await?;
        (dest_commits, Vec::new(), true)
    } else {
        ensure_foreign_commits_indexed_with_budget(tx.repo_mut(), &act.insert_after, scan_budget)
            .await?;
        ensure_foreign_commits_indexed_with_budget(tx.repo_mut(), &act.insert_before, scan_budget)
            .await?;
        let after_opt = if act.insert_after.is_empty() {
            None
        } else {
            Some(evaluate_ordered_commits(tx.repo_mut(), workspace_name, &act.insert_after).await?)
        };
        let before_opt = if act.insert_before.is_empty() {
            None
        } else {
            Some(
                evaluate_rewritable_commits(tx.repo_mut(), workspace_name, &act.insert_before)
                    .await?,
            )
        };

        match (after_opt, before_opt) {
            (Some(new_parents), Some(new_children)) => (new_parents, new_children, false),
            (Some(new_parents), None) => {
                let store = tx.repo().store().clone();
                let parent_ids: Vec<CommitId> =
                    new_parents.iter().map(|c| c.id().clone()).collect();
                let new_children: Vec<Commit> = RevsetExpression::commits(parent_ids)
                    .children()
                    .evaluate(tx.repo())
                    .map_err(|e| revset_evaluation_status("rebase children", e))?
                    .stream()
                    .commits(&store)
                    .try_collect()
                    .await
                    .map_err(|e| super::engine::backend_status("commit stream error", e))?;
                (new_parents, new_children, false)
            }
            (None, Some(new_children)) => {
                let mut seen = HashSet::new();
                let mut new_parents = Vec::new();
                let store = tx.repo().store().clone();
                for id in new_children.iter().flat_map(|c| c.parent_ids().iter()) {
                    if seen.insert(id.clone()) {
                        new_parents.push(
                            store
                                .get_commit_async(id)
                                .await
                                .map_err(backend_to_status)?,
                        );
                    }
                }
                (new_parents, new_children, false)
            }
            (None, None) => unreachable!("validated above"),
        }
    };

    if new_parents.is_empty() {
        return Err(tonic::Status::invalid_argument(
            "no revisions found to use as rebase parent",
        ));
    }
    reject_root_in_multi_parents(&new_parents, tx.repo().store().root_commit_id())?;
    if !new_children.is_empty() {
        let child_ids: Vec<CommitId> = new_children.iter().map(|c| c.id().clone()).collect();
        let parent_ids: Vec<CommitId> = new_parents.iter().map(|c| c.id().clone()).collect();
        if let Some(cycle_id) = RevsetExpression::commits(child_ids)
            .dag_range_to(&RevsetExpression::commits(parent_ids))
            .evaluate(tx.repo())
            .map_err(|e| revset_evaluation_status("rebase cycle check", e))?
            .stream()
            .try_next()
            .await
            .map_err(|e| super::engine::backend_status("index error", e))?
        {
            return Err(tonic::Status::invalid_argument(format!(
                "refusing to create a cycle: commit {} would be both an ancestor and a \
                 descendant of the rebased commits",
                short_hex(&cycle_id, 12),
            )));
        }
    }

    Ok((new_parents, new_children, is_direct_dest))
}

async fn run_rebase(
    tx: &mut Transaction,
    workspace_name: &WorkspaceName,
    act: &RebaseAction,
    outcome: &mut ActionBatchOutcome,
) -> Result<(), tonic::Status> {
    if !act.sources.is_empty() && !act.revisions.is_empty() {
        return Err(tonic::Status::invalid_argument(
            "RebaseAction cannot specify both sources and revisions",
        ));
    }
    let is_revisions_mode = !act.revisions.is_empty();
    let source_exprs: Vec<String> = if is_revisions_mode {
        act.revisions.clone()
    } else if !act.sources.is_empty() {
        act.sources.clone()
    } else {
        vec!["@".to_string()]
    };
    ensure_foreign_commits_indexed_with_budget(
        tx.repo_mut(),
        &source_exprs,
        &mut outcome.foreign_commit_scan_budget,
    )
    .await?;
    let target_commits =
        evaluate_rewritable_commits(tx.repo_mut(), workspace_name, &source_exprs).await?;
    let (new_parents, new_children, is_direct_dest) = compute_rebase_destination(
        tx,
        workspace_name,
        act,
        &mut outcome.foreign_commit_scan_budget,
    )
    .await?;

    if is_direct_dest {
        for commit in &target_commits {
            for parent in &new_parents {
                let invalid = if is_revisions_mode {
                    parent.id() == commit.id()
                } else {
                    tx.repo()
                        .index()
                        .is_ancestor(commit.id(), parent.id())
                        .await
                        .map_err(|e| super::engine::backend_status("index error", e))?
                };
                if invalid {
                    return Err(tonic::Status::invalid_argument(format!(
                        "cannot rebase {} onto itself or its descendant {}",
                        short_hex(commit.id(), 12),
                        short_hex(parent.id(), 12)
                    )));
                }
            }
        }
    }

    let target_ids: Vec<CommitId> = target_commits.iter().map(|c| c.id().clone()).collect();
    let loc = MoveCommitsLocation {
        new_parent_ids: new_parents.iter().map(|c| c.id().clone()).collect(),
        new_child_ids: new_children.iter().map(|c| c.id().clone()).collect(),
        target: if is_revisions_mode {
            MoveCommitsTarget::Commits(target_ids)
        } else {
            MoveCommitsTarget::Roots(target_ids)
        },
    };
    let rebase_options = RebaseOptions {
        empty: if act.skip_emptied {
            EmptyBehavior::AbandonNewlyEmpty
        } else {
            EmptyBehavior::Keep
        },
        rewrite_refs: RewriteRefsOptions {
            delete_abandoned_bookmarks: false,
        },
        simplify_ancestor_merge: false,
    };
    let stats = move_commits(tx.repo_mut(), &loc, &rebase_options)
        .await
        .map_err(backend_to_status)?;
    for rebased in stats.rebased_commits.values() {
        if let RebasedCommit::Rewritten(c) = rebased {
            outcome.record_touched(c.id());
        }
    }
    let trailing_options = RebaseOptions {
        empty: EmptyBehavior::Keep,
        ..rebase_options
    };
    let extra_rebased =
        rebase_descendants_tracking(tx.repo_mut(), &trailing_options, outcome).await? as u32;
    get_or_create_wc_commit(tx.repo_mut(), workspace_name, outcome).await?;

    outcome.push_tx_desc(format!(
        "rebase {} commit(s)",
        stats.num_rebased_targets + stats.num_rebased_descendants + extra_rebased
    ));
    let _ = writeln!(
        outcome.output,
        "Rebased {} commits ({} descendants, {} abandoned empty)",
        stats.num_rebased_targets,
        stats.num_rebased_descendants + extra_rebased,
        stats.num_abandoned_empty
    );
    Ok(())
}

async fn run_squash(
    tx: &mut Transaction,
    workspace_name: &WorkspaceName,
    act: &SquashAction,
    outcome: &mut ActionBatchOutcome,
) -> Result<(), tonic::Status> {
    let source_exprs: Vec<String> = if act.sources.is_empty() {
        vec!["@".to_string()]
    } else {
        act.sources.clone()
    };
    let dest_expr = if act.destination.is_empty() {
        "@-"
    } else {
        act.destination.as_str()
    };
    ensure_foreign_commits_indexed_with_budget(
        tx.repo_mut(),
        &source_exprs,
        &mut outcome.foreign_commit_scan_budget,
    )
    .await?;
    ensure_foreign_commits_indexed_with_budget(
        tx.repo_mut(),
        &[dest_expr],
        &mut outcome.foreign_commit_scan_budget,
    )
    .await?;
    let sources = evaluate_rewritable_commits(tx.repo_mut(), workspace_name, &source_exprs).await?;
    let destination =
        evaluate_single_rewritable_commit(tx.repo_mut(), workspace_name, dest_expr).await?;
    if sources.iter().any(|s| s.id() == destination.id()) {
        return Err(tonic::Status::invalid_argument(
            "cannot squash a commit into itself",
        ));
    }

    let matcher = build_path_matcher(&act.paths)?;
    let mut selections = Vec::with_capacity(sources.len());
    for commit in &sources {
        let commit_tree = commit.tree();
        let parent_commits = commit.parents().await.map_err(backend_to_status)?;
        let parent_tree = commit
            .parent_tree(tx.repo().index())
            .await
            .map_err(backend_to_status)?;
        let selected_tree = restore_tree(
            &commit_tree,
            &parent_tree,
            commit.conflict_label(),
            conflict_label_for_commits(&parent_commits),
            matcher.as_ref(),
        )
        .await
        .map_err(backend_to_status)?;
        selections.push(CommitWithSelection {
            commit: commit.clone(),
            selected_tree,
            parent_tree,
        });
    }

    let combined_desc = if !act.message.is_empty() {
        act.message.clone()
    } else {
        let mut parts = Vec::new();
        if !destination.description().trim().is_empty() {
            parts.push(destination.description().trim_end_matches('\n').to_string());
        }
        for s in &selections {
            let abandon = !act.keep_emptied && s.is_full_selection();
            if (abandon || !s.is_empty_selection()) && !s.commit.description().trim().is_empty() {
                parts.push(s.commit.description().trim_end_matches('\n').to_string());
            }
        }
        parts.join("\n")
    };

    let squashed = squash_commits(tx.repo_mut(), &selections, &destination, act.keep_emptied)
        .await
        .map_err(backend_to_status)?
        .map(|s| s.commit_builder.set_description(combined_desc).detach());
    if let Some(detached_builder) = squashed {
        let written = write_commit_dedup(tx.repo_mut(), detached_builder).await?;
        outcome.record_touched(written.id());
        let _ = writeln!(
            outcome.output,
            "Squashed into {}",
            short_commit_label(&written)
        );
        let rebased =
            rebase_descendants_tracking(tx.repo_mut(), &RebaseOptions::default(), outcome).await?;
        let new_wc = get_or_create_wc_commit(tx.repo_mut(), workspace_name, outcome).await?;
        outcome.record_touched(new_wc.id());
        outcome.push_tx_desc(format!(
            "squash {} commit(s) into {}",
            sources.len(),
            short_hex(destination.id(), 8)
        ));
        if rebased > 0 {
            let _ = writeln!(outcome.output, "Rebased {rebased} descendant commits");
        }
    } else {
        let _ = writeln!(outcome.output, "Nothing changed in squash");
    }
    Ok(())
}

async fn run_abandon(
    tx: &mut Transaction,
    workspace_name: &WorkspaceName,
    act: &AbandonAction,
    outcome: &mut ActionBatchOutcome,
) -> Result<(), tonic::Status> {
    let rev_exprs: Vec<String> = if act.revisions.is_empty() {
        vec!["@".to_string()]
    } else {
        act.revisions.clone()
    };
    ensure_foreign_commits_indexed_with_budget(
        tx.repo_mut(),
        &rev_exprs,
        &mut outcome.foreign_commit_scan_budget,
    )
    .await?;
    let commits = evaluate_rewritable_commits(tx.repo_mut(), workspace_name, &rev_exprs).await?;
    let total = commits.len();
    for commit in &commits {
        tx.repo_mut().record_abandoned_commit(commit);
    }
    let opts = RebaseOptions {
        rewrite_refs: RewriteRefsOptions {
            delete_abandoned_bookmarks: false,
        },
        ..Default::default()
    };
    let rebased = rebase_descendants_tracking(tx.repo_mut(), &opts, outcome).await?;
    let new_wc = get_or_create_wc_commit(tx.repo_mut(), workspace_name, outcome).await?;
    outcome.record_touched(new_wc.id());
    outcome.push_tx_desc(format!("abandon {total} commit(s)"));
    let _ = writeln!(outcome.output, "Abandoned {total} commits");
    if rebased > 0 {
        let _ = writeln!(outcome.output, "Rebased {rebased} descendant commits");
    }
    Ok(())
}

async fn run_restore(
    tx: &mut Transaction,
    workspace_name: &WorkspaceName,
    act: &RestoreAction,
    outcome: &mut ActionBatchOutcome,
) -> Result<(), tonic::Status> {
    let from_rev = if act.from_revision.is_empty() {
        "@-"
    } else {
        act.from_revision.as_str()
    };
    let into_rev = if act.into_revision.is_empty() {
        "@"
    } else {
        act.into_revision.as_str()
    };
    ensure_foreign_commits_indexed_with_budget(
        tx.repo_mut(),
        &[from_rev, into_rev],
        &mut outcome.foreign_commit_scan_budget,
    )
    .await?;
    let source_commit = evaluate_single_commit(tx.repo_mut(), workspace_name, from_rev).await?;
    let dest_commit =
        evaluate_single_rewritable_commit(tx.repo_mut(), workspace_name, into_rev).await?;
    let matcher = build_path_matcher(&act.paths)?;
    let new_tree = restore_tree(
        &source_commit.tree(),
        &dest_commit.tree(),
        source_commit.conflict_label(),
        dest_commit.conflict_label(),
        matcher.as_ref(),
    )
    .await
    .map_err(backend_to_status)?;

    if new_tree.tree_ids_and_labels() != dest_commit.tree().tree_ids_and_labels() {
        let builder = tx
            .repo_mut()
            .rewrite_commit(&dest_commit)
            .await
            .set_tree(new_tree)
            .detach();
        let rewritten = write_commit_dedup(tx.repo_mut(), builder).await?;
        outcome.record_touched(rewritten.id());
        let rebased =
            rebase_descendants_tracking(tx.repo_mut(), &RebaseOptions::default(), outcome).await?;
        let _ = writeln!(
            outcome.output,
            "Created {} (restored from {})",
            short_commit_label(&rewritten),
            short_hex(source_commit.id(), 8)
        );
        if rebased > 0 {
            let _ = writeln!(outcome.output, "Rebased {rebased} descendant commits");
        }
    } else {
        let _ = writeln!(outcome.output, "Nothing changed in restore");
    }
    get_or_create_wc_commit(tx.repo_mut(), workspace_name, outcome).await?;
    outcome.push_tx_desc(format!(
        "restore into {} from {}",
        short_hex(dest_commit.id(), 8),
        short_hex(source_commit.id(), 8)
    ));
    Ok(())
}

async fn ensure_bookmark_fast_forward(
    tx: &Transaction,
    name: &str,
    target_id: &CommitId,
    hint: &str,
) -> Result<(), tonic::Status> {
    let ref_name = RefName::new(name);
    let old_target = tx.repo().view().get_local_bookmark(ref_name).clone();
    if !old_target.is_present() || old_target.as_normal() == Some(target_id) {
        return Ok(());
    }
    let mut saw_any = false;
    let mut all_ancestors = true;
    for old_id in old_target.adds().flatten() {
        saw_any = true;
        if !tx
            .repo()
            .index()
            .is_ancestor(old_id, target_id)
            .await
            .map_err(|e| super::engine::backend_status("index error", e))?
        {
            all_ancestors = false;
            break;
        }
    }
    if !saw_any || !all_ancestors {
        return Err(tonic::Status::failed_precondition(format!(
            "refusing to move bookmark {name:?} backwards or sideways{hint}"
        )));
    }
    Ok(())
}

async fn run_bookmark_set(
    tx: &mut Transaction,
    workspace_name: &WorkspaceName,
    act: &BookmarkSetAction,
    outcome: &mut ActionBatchOutcome,
) -> Result<(), tonic::Status> {
    let name = validate_bookmark_name(&act.name, "BookmarkSetAction.name")?;
    let rev = if act.revision.is_empty() {
        "@"
    } else {
        act.revision.as_str()
    };
    ensure_foreign_commits_indexed_with_budget(
        tx.repo_mut(),
        &[rev],
        &mut outcome.foreign_commit_scan_budget,
    )
    .await?;
    let target = evaluate_single_commit(tx.repo_mut(), workspace_name, rev).await?;
    if target.id() == tx.repo().store().root_commit_id() {
        return Err(tonic::Status::invalid_argument(
            "cannot point bookmark to the root commit",
        ));
    }
    if !act.allow_backwards {
        ensure_bookmark_fast_forward(tx, name, target.id(), " (set allow_backwards=true)").await?;
    }
    tx.repo_mut()
        .set_local_bookmark_target(RefName::new(name), RefTarget::normal(target.id().clone()));
    outcome.push_tx_desc(format!("point bookmark {name} to {}", target.id().hex()));
    let _ = writeln!(
        outcome.output,
        "Moved/created bookmark {name} to {}",
        short_commit_label(&target)
    );
    Ok(())
}

async fn run_merge(
    tx: &mut Transaction,
    workspace_name: &WorkspaceName,
    act: &MergeAction,
    outcome: &mut ActionBatchOutcome,
) -> Result<(), tonic::Status> {
    if act.parent_revisions.is_empty() {
        return Err(tonic::Status::invalid_argument(
            "MergeAction.parent_revisions must not be empty",
        ));
    }
    let bookmark = if act.bookmark_name.is_empty() {
        None
    } else {
        Some(validate_bookmark_name(
            &act.bookmark_name,
            "MergeAction.bookmark_name",
        )?)
    };
    ensure_foreign_commits_indexed_with_budget(
        tx.repo_mut(),
        &act.parent_revisions,
        &mut outcome.foreign_commit_scan_budget,
    )
    .await?;
    let parent_commits =
        evaluate_ordered_commits(tx.repo_mut(), workspace_name, &act.parent_revisions).await?;
    reject_root_in_multi_parents(&parent_commits, tx.repo().store().root_commit_id())?;
    let parent_ids: Vec<CommitId> = parent_commits.iter().map(|c| c.id().clone()).collect();
    let merged_tree = merge_commit_trees(tx.repo().store(), tx.repo().index(), &parent_commits)
        .await
        .map_err(backend_to_status)?;
    let merge_builder = tx
        .repo_mut()
        .new_commit(parent_ids.clone(), merged_tree)
        .set_description(&act.message)
        .detach();
    let merge_commit = write_commit_dedup(tx.repo_mut(), merge_builder).await?;
    outcome.record_touched(merge_commit.id());
    outcome.created_commit_id = Some(merge_commit.id().clone());

    if let Some(bookmark) = bookmark {
        ensure_bookmark_fast_forward(
            tx,
            bookmark,
            merge_commit.id(),
            " (use BookmarkSetAction with allow_backwards=true)",
        )
        .await?;
        tx.repo_mut().set_local_bookmark_target(
            RefName::new(bookmark),
            RefTarget::normal(merge_commit.id().clone()),
        );
    }
    let new_wc_builder = tx
        .repo_mut()
        .new_commit(vec![merge_commit.id().clone()], merge_commit.tree())
        .detach();
    let new_wc = write_commit_dedup(tx.repo_mut(), new_wc_builder).await?;
    outcome.record_touched(new_wc.id());
    tx.repo_mut()
        .edit(workspace_name.to_owned(), &new_wc)
        .await
        .map_err(|e| super::engine::backend_status("edit merge child", e))?;
    rebase_descendants_tracking(tx.repo_mut(), &RebaseOptions::default(), outcome).await?;

    outcome.push_tx_desc(format!(
        "merge {} parent(s) into {}",
        parent_ids.len(),
        merge_commit.id().hex()
    ));
    let _ = writeln!(
        outcome.output,
        "Created merge commit {} with {} parent(s)",
        short_commit_label(&merge_commit),
        parent_ids.len()
    );
    Ok(())
}
