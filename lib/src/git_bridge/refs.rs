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

//! Git reference discovery, import filtering, directory/file conflict validation,
//! and atomic Git ref updates.
//!
//! # Authority and Crash-Safety Ordering
//! `discover_git_refs` reads only `HEAD`, `refs/heads/*`, `refs/remotes/*`, and
//! `refs/tags/*` without mutating the source repository, using `git for-each-ref`
//! for reftable backends and `gix` otherwise. `preflight_branch_ref_fast_forwards`
//! rejects non-fast-forward branch updates before object fetches;
//! `plan_branch_ref_updates` re-verifies fast-forward ancestry unless `--force`
//! is set and binds each edit to its observed `PreviousValue` (`MustNotExist` or
//! `MustExistAndMatch`); `plan_head_ref_update` preserves live or detached `HEAD`
//! targets in existing repositories; `write_git_refs` checks batch and on-disk
//! D/F conflicts before committing one atomic CAS `gix` ref transaction.
//!
//! # Cross-Process and RPC Boundaries
//! Reftable ref discovery invokes `git for-each-ref` through a sanitized
//! subprocess environment, skips non-UTF-8 importable ref names with a warning,
//! and fails closed on dangling ref targets.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::fs;
use std::path::Path;

use jj_server_common::ROOT_COMMIT_ID_BYTES;
use jj_server_common::backend::Commit;

use super::git_repo::git_command;

#[derive(Debug)]
pub(super) struct DiscoveredRefs {
    pub(super) heads: Vec<Vec<u8>>,
    pub(super) local_branches: BTreeMap<String, Vec<u8>>,
    pub(super) remote_branches: BTreeMap<String, Vec<u8>>,
    pub(super) skipped_non_utf8_refs: usize,
}

pub(super) async fn discover_git_refs(
    thread_safe_repo: &gix::ThreadSafeRepository,
    dot_git: &Path,
    work_dir: &Path,
    is_reftable: bool,
) -> Result<DiscoveredRefs, Box<dyn std::error::Error + Send + Sync>> {
    let mut heads: Vec<Vec<u8>> = Vec::new();
    let mut local_branches: BTreeMap<String, Vec<u8>> = BTreeMap::new();
    let mut remote_branches: BTreeMap<String, Vec<u8>> = BTreeMap::new();
    let mut skipped_non_utf8_refs: usize = 0;

    if !is_reftable {
        let repo = thread_safe_repo.to_thread_local();
        let platform = repo.references()?;
        let iter = platform.all()?;
        for ref_res in iter {
            let mut r = ref_res.map_err(|e| format!("Failed to read Git reference: {e}"))?;
            let full_name = match decode_importable_git_ref_name(r.name().as_bstr().as_ref()) {
                DecodedGitRefName::Importable(name) => name.to_owned(),
                DecodedGitRefName::Ignored => continue,
                DecodedGitRefName::SkippedNonUtf8 => {
                    skipped_non_utf8_refs += 1;
                    continue;
                }
            };
            let id = r
                .peel_to_id()
                .map_err(|e| format!("Failed to peel Git reference '{full_name}': {e}"))?;
            register_git_ref(
                &repo,
                &full_name,
                id.detach(),
                &mut heads,
                &mut local_branches,
                &mut remote_branches,
            )?;
        }

        let mut head = repo
            .head()
            .map_err(|e| format!("Failed to read Git HEAD: {e}"))?;
        if !head.is_unborn() {
            let head_commit = head
                .peel_to_commit()
                .map_err(|e| format!("Failed to resolve Git HEAD to a commit: {e}"))?;
            let bytes = head_commit.id.as_bytes().to_vec();
            if !heads.contains(&bytes) {
                heads.push(bytes);
            }
        }
    } else {
        // `gix` reads the files ref backend, so reftable repositories query `git`
        // read-only for refs and `HEAD` while reading objects through `ReftableObjectsDir`.
        let canonical_dot_git = fs::canonicalize(dot_git).map_err(|e| {
            format!(
                "Failed to canonicalize Git directory {}: {e}",
                dot_git.display()
            )
        })?;
        let cwd = if work_dir.is_dir() {
            work_dir
        } else {
            canonical_dot_git.as_path()
        };
        let out = git_command()
            .arg("--git-dir")
            .arg(&canonical_dot_git)
            .args(["for-each-ref", "--format=%(refname)%00%(objectname)"])
            .current_dir(cwd)
            .output()
            .await
            .map_err(|e| {
                format!(
                    "Failed to run `git for-each-ref` for reftable repository {}: {e}",
                    canonical_dot_git.display()
                )
            })?;
        if !out.status.success() {
            return Err(format!(
                "`git for-each-ref` failed for {} ({}): {}",
                canonical_dot_git.display(),
                out.status,
                String::from_utf8_lossy(&out.stderr).trim()
            )
            .into());
        }
        let head_out = git_command()
            .arg("--git-dir")
            .arg(&canonical_dot_git)
            .args(["rev-parse", "--verify", "--quiet", "HEAD^{commit}"])
            .current_dir(cwd)
            .output()
            .await
            .map_err(|e| {
                format!(
                    "Failed to run `git rev-parse` for reftable repository {}: {e}",
                    canonical_dot_git.display()
                )
            })?;

        let repo = thread_safe_repo.to_thread_local();
        let (reftable_refs, reftable_skipped_non_utf8) =
            parse_reftable_for_each_ref_output(&out.stdout, &canonical_dot_git)?;
        skipped_non_utf8_refs += reftable_skipped_non_utf8;
        for (name, oid) in reftable_refs {
            register_git_ref(
                &repo,
                &name,
                oid,
                &mut heads,
                &mut local_branches,
                &mut remote_branches,
            )?;
        }
        if head_out.status.success() {
            let oid = gix::hash::ObjectId::from_hex(head_out.stdout.trim_ascii()).map_err(|e| {
                format!(
                    "Invalid commit object ID {:?} returned by `git rev-parse HEAD^{{commit}}` for {}: {e}",
                    gix::bstr::BStr::new(head_out.stdout.trim_ascii()),
                    canonical_dot_git.display()
                )
            })?;
            let bytes = oid.as_bytes().to_vec();
            if !heads.contains(&bytes) {
                heads.push(bytes);
            }
        } else {
            // Only an unborn symbolic `HEAD` (pointing at a branch ref that does not yet exist)
            // may be skipped; corrupt or dangling detached `HEAD` must surface as an error.
            let sym_out = git_command()
                .arg("--git-dir")
                .arg(&canonical_dot_git)
                .args(["symbolic-ref", "--quiet", "HEAD"])
                .current_dir(cwd)
                .output()
                .await
                .map_err(|e| {
                    format!(
                        "Failed to run `git symbolic-ref` for reftable repository {}: {e}",
                        canonical_dot_git.display()
                    )
                })?;
            let is_unborn = if sym_out.status.success() {
                let raw_target = sym_out.stdout.trim_ascii();
                if raw_target.is_empty() {
                    false
                } else {
                    let target_path =
                        gix::path::try_from_bstr(gix::bstr::BStr::new(raw_target)).map_err(
                            |e| {
                                format!(
                                    "Non-UTF-8 symbolic HEAD target {:?} in reftable repository {}: {e}",
                                    gix::bstr::BStr::new(raw_target),
                                    canonical_dot_git.display()
                                )
                            },
                        )?;
                    let show_out = git_command()
                        .arg("--git-dir")
                        .arg(&canonical_dot_git)
                        .args(["show-ref", "--verify", "--quiet", "--"])
                        .arg(target_path.as_os_str())
                        .current_dir(cwd)
                        .output()
                        .await
                        .map_err(|e| {
                            format!(
                                "Failed to run `git show-ref` for reftable repository {}: {e}",
                                canonical_dot_git.display()
                            )
                        })?;
                    show_out.status.code() == Some(1)
                }
            } else {
                false
            };
            if !is_unborn {
                return Err(format!(
                    "Failed to resolve Git HEAD to a commit in reftable repository {}: {}",
                    canonical_dot_git.display(),
                    String::from_utf8_lossy(&head_out.stderr).trim()
                )
                .into());
            }
        }
    }

    Ok(DiscoveredRefs {
        heads,
        local_branches,
        remote_branches,
        skipped_non_utf8_refs,
    })
}

pub(super) fn parse_reftable_for_each_ref_output(
    stdout: &[u8],
    canonical_dot_git: &Path,
) -> Result<(Vec<(String, gix::hash::ObjectId)>, usize), Box<dyn std::error::Error + Send + Sync>> {
    let mut parsed = Vec::new();
    let mut skipped_non_utf8_refs: usize = 0;
    for line in stdout.split(|&b| b == b'\n') {
        let line = line.strip_suffix(b"\r").unwrap_or(line);
        if line.is_empty() {
            continue;
        }
        let Some(nul_idx) = line.iter().position(|&b| b == 0) else {
            return Err(format!(
                "Unexpected `git for-each-ref` output line {:?} in reftable repository {}",
                gix::bstr::BStr::new(line),
                canonical_dot_git.display()
            )
            .into());
        };
        let raw_name = &line[..nul_idx];
        let raw_hex = &line[nul_idx + 1..];
        let name = match decode_importable_git_ref_name(raw_name) {
            DecodedGitRefName::Importable(name) => name,
            DecodedGitRefName::Ignored => continue,
            DecodedGitRefName::SkippedNonUtf8 => {
                skipped_non_utf8_refs += 1;
                continue;
            }
        };
        if raw_hex.is_empty() {
            return Err(format!(
                "Failed to resolve dangling Git reference '{name}' in reftable repository {}",
                canonical_dot_git.display()
            )
            .into());
        }
        let hex_str = std::str::from_utf8(raw_hex).map_err(|e| {
            format!(
                "Invalid non-UTF-8 object ID {:?} for Git reference '{name}': {e}",
                gix::bstr::BStr::new(raw_hex)
            )
        })?;
        let oid = gix::hash::ObjectId::from_hex(hex_str.as_bytes()).map_err(|e| {
            format!("Invalid object ID {hex_str:?} for Git reference '{name}': {e}")
        })?;
        if oid.kind() != gix::hash::Kind::Sha1 {
            return Err(format!(
                "Unsupported object ID {hex_str:?} ({:?}) for Git reference '{name}': expected SHA-1",
                oid.kind()
            )
            .into());
        }
        parsed.push((name.to_string(), oid));
    }
    Ok((parsed, skipped_non_utf8_refs))
}

fn register_git_ref(
    repo: &gix::Repository,
    full_name: &str,
    oid: gix::hash::ObjectId,
    heads: &mut Vec<Vec<u8>>,
    local_branches: &mut BTreeMap<String, Vec<u8>>,
    remote_branches: &mut BTreeMap<String, Vec<u8>>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    if !is_importable_git_ref(full_name) {
        return Ok(());
    }
    let obj = repo
        .find_object(oid)
        .map_err(|e| format!("Failed to read object {oid} for Git reference '{full_name}': {e}"))?;
    let peeled = obj
        .peel_tags_to_end()
        .map_err(|e| format!("Failed to peel Git reference '{full_name}' ({oid}): {e}"))?;
    if peeled.kind != gix::object::Kind::Commit {
        if full_name.starts_with("refs/tags/") {
            return Ok(());
        }
        return Err(format!(
            "Git reference '{full_name}' points to {:?} {oid}, expected commit",
            peeled.kind
        )
        .into());
    }
    let bytes = peeled.id.as_bytes().to_vec();
    if !heads.contains(&bytes) {
        heads.push(bytes.clone());
    }
    if let Some(branch) = full_name.strip_prefix("refs/heads/")
        && !branch.is_empty()
        && branch != ".invalid"
        && branch != "HEAD"
    {
        local_branches.insert(branch.to_string(), bytes);
    } else if let Some(rem) = full_name.strip_prefix("refs/remotes/")
        && let Some((remote_name, branch_name)) = rem.split_once('/')
        && !remote_name.is_empty()
        && remote_name != "git"
        && !remote_name.contains('@')
        && !branch_name.is_empty()
        && branch_name != "HEAD"
    {
        remote_branches.insert(format!("{branch_name}@{remote_name}"), bytes);
    }
    Ok(())
}

/// Mirrors `jj git import`: only branches, remote-tracking branches (except `<remote>/HEAD` and
/// remotes containing `'@'`, which cannot be encoded unambiguously in `<bookmark>@<remote>`), and
/// tags make commits visible. `refs/jj/keep/*`, `refs/stash`, `refs/notes/*`, `refs/pull/*`, and
/// other namespaces hold commits that jj does not show. Tags only keep their commits visible
/// because the server `View` has no tags yet.
fn is_importable_git_ref_bytes(full_name: &[u8]) -> bool {
    if let Some(remote_ref) = full_name.strip_prefix(b"refs/remotes/") {
        return remote_ref
            .iter()
            .position(|&b| b == b'/')
            .is_some_and(|idx| {
                let remote = &remote_ref[..idx];
                let branch = &remote_ref[idx + 1..];
                !remote.is_empty()
                    && remote != b"git"
                    && !remote.contains(&b'@')
                    && !branch.is_empty()
                    && branch != b"HEAD"
            });
    }
    full_name
        .strip_prefix(b"refs/heads/")
        .is_some_and(|b| !b.is_empty() && b != b".invalid" && b != b"HEAD")
        || full_name
            .strip_prefix(b"refs/tags/")
            .is_some_and(|t| !t.is_empty())
}

pub(super) fn is_importable_git_ref(full_name: &str) -> bool {
    is_importable_git_ref_bytes(full_name.as_bytes())
}

#[derive(Debug, PartialEq, Eq)]
pub(super) enum DecodedGitRefName<'a> {
    Importable(&'a str),
    Ignored,
    SkippedNonUtf8,
}

pub(super) fn decode_importable_git_ref_name(raw_name: &[u8]) -> DecodedGitRefName<'_> {
    if !is_importable_git_ref_bytes(raw_name) {
        return DecodedGitRefName::Ignored;
    }
    match std::str::from_utf8(raw_name) {
        Ok(name) => DecodedGitRefName::Importable(name),
        Err(e) => {
            tracing::warn!(
                ref_name = %gix::bstr::BStr::new(raw_name),
                error = %e,
                "Skipping non-UTF-8 Git reference during import"
            );
            DecodedGitRefName::SkippedNonUtf8
        }
    }
}

/// Returns `refs/heads/<name>` if `name` is a valid Git branch name. Bookmark names in the `View`
/// are arbitrary strings, so this check keeps names such as `../config`, `/home/user/file`,
/// `-flag`, or `HEAD` from reaching the ref store.
pub(super) fn git_branch_ref_name(name: &str) -> Option<gix::refs::FullName> {
    if name == "HEAD" || name.starts_with('-') {
        return None;
    }
    gix::refs::FullName::try_from(format!("refs/heads/{name}")).ok()
}

pub(super) fn check_batch_df_ref_conflicts(
    ref_names: &BTreeSet<String>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    for name in ref_names {
        for (slash_idx, _) in name.match_indices('/') {
            let prefix = &name[..slash_idx];
            if ref_names.contains(prefix) {
                return Err(format!(
                    "Git ref directory/file conflict between '{prefix}' and '{name}'"
                )
                .into());
            }
        }
    }
    Ok(())
}

pub(super) fn check_existing_df_ref_conflicts(
    repo: &gix::Repository,
    update_names: &BTreeSet<String>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let mut existing_refs: HashSet<String> = HashSet::new();
    for ref_res in repo.references()?.all()? {
        let r = ref_res.map_err(|e| format!("Failed to read existing Git reference: {e}"))?;
        existing_refs.insert(r.name().as_bstr().to_string());
    }
    for name in update_names {
        for (slash_idx, _) in name.match_indices('/') {
            let prefix = &name[..slash_idx];
            if existing_refs.contains(prefix) {
                return Err(format!(
                    "Git ref directory/file conflict between existing '{prefix}' and '{name}'"
                )
                .into());
            }
        }
    }
    for existing in &existing_refs {
        for (slash_idx, _) in existing.match_indices('/') {
            let prefix = &existing[..slash_idx];
            if update_names.contains(prefix) {
                return Err(format!(
                    "Git ref directory/file conflict between '{prefix}' and existing '{existing}'"
                )
                .into());
            }
        }
    }
    Ok(())
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct PlannedRefUpdate {
    pub(super) name: gix::refs::FullName,
    pub(super) new: gix::refs::Target,
    pub(super) expected: gix::refs::transaction::PreviousValue,
}

fn find_exact_ref(
    repo: &gix::Repository,
    name: &gix::refs::FullNameRef,
) -> Result<Option<gix::refs::Target>, Box<dyn std::error::Error + Send + Sync>> {
    let found = repo.try_find_reference(name.as_bstr()).map_err(|e| {
        format!(
            "Failed to inspect existing Git reference '{}': {e}",
            name.as_bstr()
        )
    })?;
    Ok(found
        .filter(|r| r.name() == name)
        .map(|r| r.detach().target))
}

enum FastForwardCheck {
    Allowed,
    NonFastForward { reason: Option<String> },
}

fn check_existing_commit_object(
    repo: &gix::Repository,
    existing_oid: gix::hash::ObjectId,
) -> Result<Option<FastForwardCheck>, Box<dyn std::error::Error + Send + Sync>> {
    // Treat missing or non-commit targets (e.g. dangling refs, blobs, trees, or tags) as
    // non-fast-forward unless `--force` is set.
    let Some(header) = repo
        .try_find_header(existing_oid)
        .map_err(|e| format!("Failed to inspect existing Git object {existing_oid}: {e}"))?
    else {
        return Ok(Some(FastForwardCheck::NonFastForward {
            reason: Some("missing object".to_string()),
        }));
    };
    if header.kind() != gix::object::Kind::Commit {
        return Ok(Some(FastForwardCheck::NonFastForward {
            reason: Some(format!("non-commit {:?} object", header.kind())),
        }));
    }
    Ok(None)
}

fn build_topo_index<'a>(
    commit_map: &HashMap<Vec<u8>, Commit>,
    topo_commits: &'a [Vec<u8>],
) -> HashMap<&'a [u8], usize> {
    let topo_index: HashMap<&'a [u8], usize> = topo_commits
        .iter()
        .enumerate()
        .map(|(idx, cid)| (cid.as_slice(), idx))
        .collect();
    debug_assert_eq!(
        topo_index.len(),
        topo_commits.len(),
        "topo_commits must not contain duplicate commit IDs"
    );
    debug_assert!(
        topo_index.iter().all(|(cid, &idx)| {
            commit_map.get(*cid).is_some_and(|commit| {
                commit.parent_commit_ids.iter().all(|parent| {
                    parent.as_slice() == ROOT_COMMIT_ID_BYTES
                        || !commit_map.contains_key(parent.as_slice())
                        || topo_index
                            .get(parent.as_slice())
                            .is_some_and(|&parent_idx| parent_idx < idx)
                })
            })
        }),
        "topo_commits must be in oldest-first topological order"
    );
    topo_index
}

/// Returns `true` iff `ancestor_id` equals `descendant_id` or is reachable from `descendant_id`
/// via non-root parent links in `commit_map`.
///
/// `topo_index` must map commits in `commit_map` to an oldest-first topological order (every
/// non-root parent has a strictly smaller index than its child), enabling O(1) rewind rejection
/// and pruning BFS branches once their index falls at or below `ancestor_id`'s index.
pub(super) fn is_ancestor_in_commit_map(
    ancestor_id: &[u8],
    descendant_id: &[u8],
    commit_map: &HashMap<Vec<u8>, Commit>,
    topo_index: &HashMap<&[u8], usize>,
) -> bool {
    if ancestor_id == descendant_id {
        return true;
    }
    let (Some(&ancestor_idx), Some(&desc_idx)) =
        (topo_index.get(ancestor_id), topo_index.get(descendant_id))
    else {
        return false;
    };
    if desc_idx <= ancestor_idx {
        return false;
    }
    let mut visited: HashSet<&[u8]> = HashSet::new();
    let mut queue: VecDeque<&[u8]> = VecDeque::new();
    visited.insert(descendant_id);
    queue.push_back(descendant_id);
    while let Some(curr) = queue.pop_front() {
        let Some(commit) = commit_map.get(curr) else {
            continue;
        };
        for parent in &commit.parent_commit_ids {
            let parent_bytes = parent.as_slice();
            if parent_bytes == ROOT_COMMIT_ID_BYTES {
                continue;
            }
            if parent_bytes == ancestor_id {
                return true;
            }
            // In oldest-first topological order, no ancestor of a commit with index <= ancestor_idx
            // can have index == ancestor_idx.
            if topo_index
                .get(parent_bytes)
                .is_some_and(|&idx| idx > ancestor_idx)
                && visited.insert(parent_bytes)
            {
                queue.push_back(parent_bytes);
            }
        }
    }
    false
}

fn format_non_fast_forward_error(
    name: &gix::refs::FullNameRef,
    existing_target: &gix::refs::Target,
    new_target: &gix::refs::Target,
    reason: Option<&str>,
) -> String {
    let ref_label = name.as_bstr().to_string();
    let branch_label = ref_label.strip_prefix("refs/heads/").unwrap_or(&ref_label);
    match (existing_target, new_target) {
        (gix::refs::Target::Object(old_oid), gix::refs::Target::Object(new_oid)) => match reason {
            Some(reason) => format!(
                "  {branch_label} ({ref_label}: existing {old_oid} [{reason}], incoming {new_oid})"
            ),
            None => {
                format!("  {branch_label} ({ref_label}: existing {old_oid}, incoming {new_oid})")
            }
        },
        (gix::refs::Target::Symbolic(sym), gix::refs::Target::Object(new_oid)) => format!(
            "  {branch_label} ({ref_label}: existing symbolic ref '{}', incoming {new_oid})",
            sym.as_bstr()
        ),
        (_, new_target) => format!(
            "  {branch_label} ({ref_label}: existing {existing_target}, incoming {new_target})"
        ),
    }
}

fn non_fast_forward_batch_error(
    non_ff_errors: &[String],
) -> Box<dyn std::error::Error + Send + Sync> {
    format!(
        "Refusing non-fast-forward Git branch update(s):\n{}\nRe-run `jj server export-git --force` to overwrite existing diverged branches, or reconcile them first.",
        non_ff_errors.join("\n")
    )
    .into()
}

fn collect_local_boundary_parents(
    descendant_id: &[u8],
    commit_map: &HashMap<Vec<u8>, Commit>,
) -> Vec<gix::hash::ObjectId> {
    let mut visited: HashSet<&[u8]> = HashSet::new();
    let mut queue: VecDeque<&[u8]> = VecDeque::new();
    let mut boundary_seen: HashSet<gix::hash::ObjectId> = HashSet::new();
    let mut boundary: Vec<gix::hash::ObjectId> = Vec::new();
    visited.insert(descendant_id);
    queue.push_back(descendant_id);
    while let Some(curr) = queue.pop_front() {
        let Some(commit) = commit_map.get(curr) else {
            continue;
        };
        for parent in &commit.parent_commit_ids {
            let parent_bytes = parent.as_slice();
            if parent_bytes == ROOT_COMMIT_ID_BYTES {
                continue;
            }
            if commit_map.contains_key(parent_bytes) {
                if visited.insert(parent_bytes) {
                    queue.push_back(parent_bytes);
                }
            } else if let Ok(oid) = gix::hash::ObjectId::try_from(parent_bytes)
                && boundary_seen.insert(oid)
            {
                boundary.push(oid);
            }
        }
    }
    boundary
}

/// Preflights fast-forward ancestry for existing branch refs against the loaded JJ Server
/// `commit_map` and already-present commits in `repo`'s ODB before fetching trees/blobs or
/// writing loose objects into `repo`.
///
/// `commit_map` holds all incoming commits not yet present in `repo` (ordered oldest-first in
/// `topo_commits`), while any parent outside `commit_map` is already present in `repo`'s ODB.
/// Callers still run [`plan_branch_ref_updates`] right before [`write_git_refs`] to re-verify
/// against the live ODB and keep the CAS window minimal.
pub(super) fn preflight_branch_ref_fast_forwards(
    repo: &gix::Repository,
    updates: &[(gix::refs::FullName, gix::refs::Target)],
    commit_map: &HashMap<Vec<u8>, Commit>,
    topo_commits: &[Vec<u8>],
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let cache = repo.commit_graph_if_enabled()?;
    let mut graph = repo.revision_graph(cache.as_ref());
    let mut non_ff_errors: Vec<String> = Vec::new();
    let mut topo_index: Option<HashMap<&[u8], usize>> = None;

    for (name, new) in updates {
        let Some(existing_target) = find_exact_ref(repo, name.as_ref())? else {
            continue;
        };
        if &existing_target == new {
            continue;
        }
        match (&existing_target, new) {
            (gix::refs::Target::Object(old_oid), gix::refs::Target::Object(new_oid)) => {
                let check = match check_existing_commit_object(repo, *old_oid)? {
                    Some(non_ff) => non_ff,
                    None if commit_map.contains_key(new_oid.as_bytes()) => {
                        let topo_index = topo_index
                            .get_or_insert_with(|| build_topo_index(commit_map, topo_commits));
                        if is_ancestor_in_commit_map(
                            old_oid.as_bytes(),
                            new_oid.as_bytes(),
                            commit_map,
                            topo_index,
                        ) {
                            FastForwardCheck::Allowed
                        } else {
                            let boundary =
                                collect_local_boundary_parents(new_oid.as_bytes(), commit_map);
                            if boundary.is_empty() {
                                FastForwardCheck::NonFastForward { reason: None }
                            } else {
                                check_fast_forward_many(repo, *old_oid, &boundary, &mut graph)?
                            }
                        }
                    }
                    None => check_fast_forward(repo, *old_oid, *new_oid, &mut graph)?,
                };
                if let FastForwardCheck::NonFastForward { reason } = check {
                    non_ff_errors.push(format_non_fast_forward_error(
                        name.as_ref(),
                        &existing_target,
                        new,
                        reason.as_deref(),
                    ));
                }
            }
            _ => {
                non_ff_errors.push(format_non_fast_forward_error(
                    name.as_ref(),
                    &existing_target,
                    new,
                    None,
                ));
            }
        }
    }

    if !non_ff_errors.is_empty() {
        return Err(non_fast_forward_batch_error(&non_ff_errors));
    }

    Ok(())
}

fn check_fast_forward_many(
    repo: &gix::Repository,
    existing_oid: gix::hash::ObjectId,
    descendant_oids: &[gix::hash::ObjectId],
    graph: &mut gix::revwalk::Graph<
        '_,
        '_,
        gix::revwalk::graph::Commit<gix::revision::plumbing::merge_base::Flags>,
    >,
) -> Result<FastForwardCheck, Box<dyn std::error::Error + Send + Sync>> {
    if descendant_oids.is_empty() {
        return Ok(FastForwardCheck::NonFastForward { reason: None });
    }
    if descendant_oids.contains(&existing_oid) {
        return Ok(FastForwardCheck::Allowed);
    }
    if let Some(non_ff) = check_existing_commit_object(repo, existing_oid)? {
        return Ok(non_ff);
    }
    let is_ancestor = match repo.merge_bases_many_with_graph(existing_oid, descendant_oids, graph) {
        Ok(bases) => bases.iter().any(|b| b.detach() == existing_oid),
        // If an existing local branch lives in a shallow repo whose ancestor of `existing_oid`
        // is absent, fall back to walking `descendant_oids`'s complete ancestry directly.
        Err(_) => {
            let mut walk = repo
                .rev_walk(descendant_oids.iter().copied())
                .all()
                .map_err(|e| {
                    format!("Failed to walk commit ancestry from {descendant_oids:?}: {e}")
                })?;
            let mut found = false;
            for entry in &mut walk {
                let info = entry.map_err(|e| {
                    format!("Failed to walk commit ancestry from {descendant_oids:?}: {e}")
                })?;
                if info.id == existing_oid {
                    found = true;
                    break;
                }
            }
            found
        }
    };
    if is_ancestor {
        Ok(FastForwardCheck::Allowed)
    } else {
        Ok(FastForwardCheck::NonFastForward { reason: None })
    }
}

fn check_fast_forward(
    repo: &gix::Repository,
    existing_oid: gix::hash::ObjectId,
    new_oid: gix::hash::ObjectId,
    graph: &mut gix::revwalk::Graph<
        '_,
        '_,
        gix::revwalk::graph::Commit<gix::revision::plumbing::merge_base::Flags>,
    >,
) -> Result<FastForwardCheck, Box<dyn std::error::Error + Send + Sync>> {
    check_fast_forward_many(repo, existing_oid, &[new_oid], graph)
}

/// Inspects existing branch refs in `repo`, enforces fast-forward ancestry unless `force` is set,
/// and returns compare-and-swap [`PlannedRefUpdate`]s (`MustNotExist` for absent refs,
/// `MustExistAndMatch` for existing refs) so concurrent pushes or deletions fail the transaction
/// cleanly.
pub(super) fn plan_branch_ref_updates(
    repo: &gix::Repository,
    updates: Vec<(gix::refs::FullName, gix::refs::Target)>,
    force: bool,
) -> Result<Vec<PlannedRefUpdate>, Box<dyn std::error::Error + Send + Sync>> {
    use gix::refs::transaction::PreviousValue;

    let cache = repo.commit_graph_if_enabled()?;
    let mut graph = repo.revision_graph(cache.as_ref());
    let mut planned = Vec::with_capacity(updates.len());
    let mut non_ff_errors: Vec<String> = Vec::new();

    for (name, new) in updates {
        let Some(existing_target) = find_exact_ref(repo, name.as_ref())? else {
            planned.push(PlannedRefUpdate {
                name,
                new,
                expected: PreviousValue::MustNotExist,
            });
            continue;
        };
        if !force && existing_target != new {
            match (&existing_target, &new) {
                (gix::refs::Target::Object(old_oid), gix::refs::Target::Object(new_oid)) => {
                    if let FastForwardCheck::NonFastForward { reason } =
                        check_fast_forward(repo, *old_oid, *new_oid, &mut graph)?
                    {
                        non_ff_errors.push(format_non_fast_forward_error(
                            name.as_ref(),
                            &existing_target,
                            &new,
                            reason.as_deref(),
                        ));
                    }
                }
                _ => {
                    non_ff_errors.push(format_non_fast_forward_error(
                        name.as_ref(),
                        &existing_target,
                        &new,
                        None,
                    ));
                }
            }
        }
        planned.push(PlannedRefUpdate {
            name,
            new,
            expected: PreviousValue::MustExistAndMatch(existing_target),
        });
    }

    if !non_ff_errors.is_empty() {
        return Err(non_fast_forward_batch_error(&non_ff_errors));
    }

    Ok(planned)
}

/// Plans an optional compare-and-swap `HEAD` update for `export-git`.
///
/// Newly created repositories always point `HEAD` at `default_branch`. Pre-existing non-bare
/// repositories never repoint `HEAD` (to keep the working tree and index in sync). Pre-existing
/// bare repositories preserve any existing live or detached `HEAD`, as well as an unborn symbolic
/// `HEAD` whose referent is being created in `branch_ref_names`; they only update `HEAD` when it
/// is missing or unborn on a branch that neither exists nor is being exported.
pub(super) fn plan_head_ref_update(
    repo: &gix::Repository,
    newly_created: bool,
    is_bare: bool,
    branch_ref_names: &BTreeSet<String>,
    default_branch: &str,
) -> Result<Option<PlannedRefUpdate>, Box<dyn std::error::Error + Send + Sync>> {
    use gix::refs::transaction::PreviousValue;

    let head_name: gix::refs::FullName = "HEAD".try_into()?;
    let head_target = git_branch_ref_name(default_branch).ok_or("invalid default branch")?;
    let new_target = gix::refs::Target::Symbolic(head_target);

    if newly_created {
        let expected = match find_exact_ref(repo, head_name.as_ref())? {
            Some(observed) => PreviousValue::MustExistAndMatch(observed),
            None => PreviousValue::MustNotExist,
        };
        return Ok(Some(PlannedRefUpdate {
            name: head_name,
            new: new_target,
            expected,
        }));
    }

    if !is_bare {
        return Ok(None);
    }

    let Some(observed_head) = find_exact_ref(repo, head_name.as_ref())? else {
        return Ok(Some(PlannedRefUpdate {
            name: head_name,
            new: new_target,
            expected: PreviousValue::MustNotExist,
        }));
    };

    let head = repo
        .head()
        .map_err(|e| format!("Failed to inspect Git HEAD: {e}"))?;
    if !head.is_unborn() {
        return Ok(None);
    }
    if head
        .referent_name()
        .is_some_and(|r| branch_ref_names.contains(&r.as_bstr().to_string()))
    {
        return Ok(None);
    }

    Ok(Some(PlannedRefUpdate {
        name: head_name,
        new: new_target,
        expected: PreviousValue::MustExistAndMatch(observed_head),
    }))
}

/// Applies all planned branch and `HEAD` updates in one atomic CAS `gix` ref transaction so a lock,
/// concurrent ref update, or directory/file ref conflict never leaves partially updated refs on
/// disk.
pub(super) fn write_git_refs(
    repo: &gix::Repository,
    updates: Vec<PlannedRefUpdate>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    use gix::refs::transaction::{Change, LogChange, RefEdit, RefLog};

    // Check directory/file ref conflicts (e.g. `refs/heads/foo` alongside `refs/heads/foo/bar`)
    // before opening the gix files transaction: lockfiles (`foo.lock` vs `foo/bar.lock`) do not
    // collide during `prepare()`, so a conflict would otherwise fail mid-`commit()` after earlier
    // refs in the batch were already renamed into place.
    let mut update_names: BTreeSet<String> = BTreeSet::new();
    for update in &updates {
        update_names.insert(update.name.as_bstr().to_string());
    }
    check_batch_df_ref_conflicts(&update_names)?;
    check_existing_df_ref_conflicts(repo, &update_names)?;

    let edits: Vec<RefEdit> = updates
        .into_iter()
        .map(|update| RefEdit {
            change: Change::Update {
                log: LogChange {
                    mode: RefLog::AndReference,
                    force_create_reflog: false,
                    message: "jj server export-git".into(),
                },
                expected: update.expected,
                new: update.new,
            },
            name: update.name,
            deref: false,
        })
        .collect();
    // Reflog entries need a committer, and Git may have no identity configured.
    let mut fallback_time_buf = gix::date::parse::TimeBuf::default();
    let fallback_time_str = gix::date::Time::now_utc().to_str(&mut fallback_time_buf);
    let committer = repo
        .committer()
        .transpose()?
        .unwrap_or(gix::actor::SignatureRef {
            name: "jj server export-git".into(),
            email: "".into(),
            time: fallback_time_str,
        });
    let fail_mode = gix::lock::acquire::Fail::Immediately;
    repo.refs
        .transaction()
        .prepare(edits, fail_mode, fail_mode)
        .map_err(|e| {
            format!("Failed to prepare atomic Git ref transaction (a concurrent ref update may have occurred): {e}")
        })?
        .commit(Some(committer))
        .map_err(|e| format!("Failed to commit atomic Git ref transaction: {e}"))?;
    Ok(())
}
