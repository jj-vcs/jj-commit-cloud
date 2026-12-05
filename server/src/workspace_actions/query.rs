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

use std::collections::{HashMap, HashSet};
use std::fmt::Write as _;
use std::io::Write as _;
use std::pin::pin;

use futures::{StreamExt as _, TryStreamExt as _};
use jj_lib::backend::{
    BackendError, CommitId, FileId, MergedTreeValue, MergedTreeValueExt as _, SymlinkId, Timestamp,
    TreeValue,
};
use jj_lib::commit::Commit;
use jj_lib::conflict_labels::ConflictLabels;
use jj_lib::conflicts::{
    ConflictMarkerStyle, ConflictMaterializeOptions, materialize_merge_result,
    resolve_file_executable,
};
use jj_lib::diff_presentation::LineCompareMode;
use jj_lib::diff_presentation::unified::{DiffLineType, unified_diff_hunks};
use jj_lib::evolution::walk_predecessors;
use jj_lib::hex_util::encode_reverse_hex;
use jj_lib::matchers::{EverythingMatcher, Matcher};
use jj_lib::merge::{Diff, Merge};
use jj_lib::merged_tree::MergedTree;
use jj_lib::object_id::ObjectId as _;
use jj_lib::op_walk;
use jj_lib::ref_name::WorkspaceName;
use jj_lib::repo::Repo;
use jj_lib::repo_path::RepoPath;
use jj_lib::store::Store as JjStore;

use super::revset_eval::{
    build_path_matcher, evaluate_commits_bounded, evaluate_single_commit,
    evaluate_union_commits_bounded,
};
use super::snapshot::{BoundedVecWriter, read_file_bounded};
use crate::jj_lib_adapters::ServerBackend;

pub(crate) const DEFAULT_QUERY_MAX_BYTES: usize = 65_536;
const DEFAULT_LIST_LIMIT: usize = 100;
const DEFAULT_LOG_LIMIT: usize = 1_000;
const MAX_QUERY_LIST_LIMIT: usize = 10_000;
const MAX_QUERY_OUTPUT_BYTES: usize = 16 * 1024 * 1024;
const MAX_QUERY_TEMPLATE_BYTES: usize = 4 * 1024;

/// Maximum uncompressed blob bytes read for one diff side (file or conflict) in `Query`.
pub(crate) const MAX_DIFF_SIDE_INPUT_BYTES: usize = 4 * 1024 * 1024;
/// Maximum cumulative uncompressed blob bytes read across all diffed files in a single `Query`.
pub(crate) const MAX_DIFF_TOTAL_INPUT_BYTES: usize = 16 * 1024 * 1024;

const DUMMY_DIFF_HASH: &str = "0000000000";

/// Tracks per-side and cumulative per-RPC diff-input byte limits across all `render_tree_diff`
/// calls in one `Query` RPC (`diff`, `log -p`, `show`, `evolog -p`).
#[derive(Clone, Copy, Debug)]
pub(crate) struct DiffInputBudget {
    per_side_cap: usize,
    remaining_total: usize,
    exhausted: bool,
}

impl Default for DiffInputBudget {
    fn default() -> Self {
        Self::new(MAX_DIFF_SIDE_INPUT_BYTES, MAX_DIFF_TOTAL_INPUT_BYTES)
    }
}

impl DiffInputBudget {
    pub(crate) fn new(per_side_cap: usize, total_cap: usize) -> Self {
        Self {
            per_side_cap,
            remaining_total: total_cap,
            exhausted: false,
        }
    }

    pub(crate) fn is_exhausted(&self) -> bool {
        self.exhausted
    }
}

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

/// Validated `Query` command and arguments parsed once before indexing foreign commits or
/// running against a repository snapshot.
pub(crate) struct ParsedQuery {
    max_bytes: usize,
    kind: ParsedQueryKind,
}

enum ParsedQueryKind {
    Status,
    Diff {
        revisions: Vec<String>,
        from_rev: Option<String>,
        to_rev: Option<String>,
        mode: DiffFormatMode,
        paths: Vec<String>,
    },
    Log {
        revisions: Vec<String>,
        limit: Option<usize>,
        no_graph: bool,
        template: Option<String>,
        show_summary: bool,
        show_patch: bool,
        paths: Vec<String>,
    },
    Show {
        rev: Option<String>,
        mode: DiffFormatMode,
        no_patch: bool,
    },
    OpLog {
        limit: Option<usize>,
        no_graph: bool,
    },
    Evolog {
        rev: Option<String>,
        limit: Option<usize>,
        show_patch: bool,
        no_graph: bool,
    },
    Resolve {
        rev: Option<String>,
        paths: Vec<String>,
    },
    Revset {
        expr: Option<String>,
    },
}

fn backend_err(err: BackendError) -> tonic::Status {
    super::engine::backend_status("jj query backend error", err)
}

pub(crate) fn format_timestamp(ts: &Timestamp) -> String {
    let millis = ts.timestamp.0;
    let formatted = jiff::Timestamp::from_millisecond(millis)
        .ok()
        .and_then(|t| {
            let offset = jiff::tz::Offset::from_seconds(ts.tz_offset.saturating_mul(60)).ok()?;
            Some(
                t.to_zoned_datetime(jiff::tz::TimeZone::fixed(offset))
                    .strftime("%Y-%m-%d %H:%M:%S %:z")
                    .to_string(),
            )
        });
    formatted.unwrap_or_else(|| format!("{millis}ms"))
}

fn short(hex: &str, len: usize) -> &str {
    &hex[..hex.len().min(len)]
}

fn is_binary_content(contents: &[u8]) -> bool {
    // Matches git/jj binary detection heuristic.
    const PEEK_SIZE: usize = 8000;
    contents[..PEEK_SIZE.min(contents.len())].contains(&b'\0')
}

fn format_commit_oneliner(repo: &dyn Repo, commit: &Commit) -> String {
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

fn effective_output_cap(max_bytes: i64) -> Result<usize, tonic::Status> {
    if max_bytes < 0 {
        return Err(tonic::Status::invalid_argument(
            "max_bytes must be non-negative",
        ));
    }
    if max_bytes == 0 {
        Ok(DEFAULT_QUERY_MAX_BYTES)
    } else {
        Ok(usize::try_from(max_bytes)
            .unwrap_or(MAX_QUERY_OUTPUT_BYTES)
            .min(MAX_QUERY_OUTPUT_BYTES))
    }
}

fn cap_utf8_output(mut s: String, cap: usize) -> (String, bool) {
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

enum DiffSidePlan {
    Absent,
    File {
        id: FileId,
        executable: bool,
    },
    Symlink {
        id: SymlinkId,
    },
    GitSubmodule {
        id: CommitId,
    },
    FileConflict {
        ids: Merge<Option<FileId>>,
        labels: ConflictLabels,
        executable: Option<bool>,
    },
    OtherConflict {
        conflict: MergedTreeValue,
        labels: ConflictLabels,
    },
}

impl DiffSidePlan {
    fn from_value(value: MergedTreeValue, tree_labels: &ConflictLabels) -> Option<Self> {
        match value.into_resolved() {
            Ok(None) => Some(Self::Absent),
            Ok(Some(TreeValue::File { id, executable, .. })) => Some(Self::File { id, executable }),
            Ok(Some(TreeValue::Symlink(id))) => Some(Self::Symlink { id }),
            Ok(Some(TreeValue::GitSubmodule(id))) => Some(Self::GitSubmodule { id }),
            Ok(Some(TreeValue::Tree(_))) => None,
            Err(conflict) => {
                if let (Some(unsimplified_ids), Some(executable_bits)) =
                    (conflict.to_file_id_merge(), conflict.to_executable_merge())
                {
                    let (labels, ids) = tree_labels.simplify_with(&unsimplified_ids);
                    let executable = resolve_file_executable(&executable_bits);
                    Some(Self::FileConflict {
                        ids,
                        labels,
                        executable,
                    })
                } else {
                    Some(Self::OtherConflict {
                        conflict,
                        labels: tree_labels.clone(),
                    })
                }
            }
        }
    }

    fn mode(&self) -> Option<&'static str> {
        match self {
            Self::Absent => None,
            Self::File { executable, .. } => Some(if *executable { "100755" } else { "100644" }),
            Self::Symlink { .. } => Some("120000"),
            Self::GitSubmodule { .. } => Some("040000"),
            Self::FileConflict { executable, .. } => Some(if *executable == Some(true) {
                "100755"
            } else {
                "100644"
            }),
            Self::OtherConflict { .. } => Some("100644"),
        }
    }

    fn short_hash(&self) -> String {
        match self {
            Self::File { id, .. } => short(&id.hex(), 10).to_string(),
            Self::Symlink { id } => short(&id.hex(), 10).to_string(),
            Self::GitSubmodule { id } => short(&id.hex(), 10).to_string(),
            Self::Absent | Self::FileConflict { .. } | Self::OtherConflict { .. } => {
                DUMMY_DIFF_HASH.to_string()
            }
        }
    }

    fn collect_file_ids(&self, out: &mut Vec<FileId>, seen: &mut HashSet<FileId>) {
        match self {
            Self::File { id, .. } => {
                if seen.insert(id.clone()) {
                    out.push(id.clone());
                }
            }
            Self::FileConflict { ids, .. } => {
                for id in ids.iter().flatten() {
                    if seen.insert(id.clone()) {
                        out.push(id.clone());
                    }
                }
            }
            Self::Absent
            | Self::Symlink { .. }
            | Self::GitSubmodule { .. }
            | Self::OtherConflict { .. } => {}
        }
    }

    /// Returns `(known_total_bytes, exceeds_per_side_cap)` using metadata sizes.
    fn known_bytes_and_oversized(
        &self,
        sizes: &HashMap<FileId, u64>,
        per_side_cap: u64,
    ) -> (u64, bool) {
        match self {
            Self::File { id, .. } => match sizes.get(id) {
                Some(&sz) => (sz, sz > per_side_cap),
                None => (0, false),
            },
            Self::FileConflict { ids, .. } => {
                let mut sum = 0u64;
                for id in ids.iter().flatten() {
                    if let Some(&sz) = sizes.get(id) {
                        if sz > per_side_cap {
                            return (sum.saturating_add(sz), true);
                        }
                        sum = sum.saturating_add(sz);
                        if sum > per_side_cap {
                            return (sum, true);
                        }
                    }
                }
                (sum, false)
            }
            Self::Absent
            | Self::Symlink { .. }
            | Self::GitSubmodule { .. }
            | Self::OtherConflict { .. } => (0, false),
        }
    }
}

enum BoundedSideLoad {
    Loaded { is_binary: bool, contents: Vec<u8> },
    TooLarge,
    BudgetExhausted,
}

async fn load_diff_side(
    store: &JjStore,
    path: &RepoPath,
    plan: &DiffSidePlan,
    mat_opts: &ConflictMaterializeOptions,
    budget: &mut DiffInputBudget,
) -> Result<BoundedSideLoad, tonic::Status> {
    match plan {
        DiffSidePlan::Absent | DiffSidePlan::GitSubmodule { .. } => Ok(BoundedSideLoad::Loaded {
            is_binary: false,
            contents: Vec::new(),
        }),
        DiffSidePlan::Symlink { id } => {
            let target = match store.read_symlink(path, id).await {
                Ok(t) => t,
                Err(BackendError::ReadAccessDenied { source, .. }) => {
                    return Err(tonic::Status::permission_denied(format!(
                        "access denied reading {}: {source}",
                        path.as_internal_file_string()
                    )));
                }
                Err(err) => return Err(backend_err(err)),
            };
            Ok(BoundedSideLoad::Loaded {
                is_binary: false,
                contents: target.into_bytes(),
            })
        }
        DiffSidePlan::OtherConflict { conflict, labels } => Ok(BoundedSideLoad::Loaded {
            is_binary: false,
            contents: conflict.describe(labels).into_bytes(),
        }),
        DiffSidePlan::File { id, .. } => {
            let capped_by_total = budget.remaining_total < budget.per_side_cap;
            let cap = budget.per_side_cap.min(budget.remaining_total);
            let Some(bytes) = read_file_bounded(store, path, id, cap).await? else {
                if capped_by_total {
                    budget.exhausted = true;
                    return Ok(BoundedSideLoad::BudgetExhausted);
                }
                return Ok(BoundedSideLoad::TooLarge);
            };
            budget.remaining_total = budget.remaining_total.saturating_sub(bytes.len());
            let is_binary = is_binary_content(&bytes);
            Ok(BoundedSideLoad::Loaded {
                is_binary,
                contents: bytes,
            })
        }
        DiffSidePlan::FileConflict { ids, labels, .. } => {
            let capped_by_total = budget.remaining_total < budget.per_side_cap;
            let max_side_input = budget.per_side_cap.min(budget.remaining_total);
            let mut read_so_far = 0usize;
            let mut side_contents = Vec::with_capacity(ids.as_slice().len());
            for term in ids.as_slice() {
                match term {
                    Some(fid) => {
                        let side_limit = max_side_input.saturating_sub(read_so_far);
                        let Some(bytes) = read_file_bounded(store, path, fid, side_limit).await?
                        else {
                            if capped_by_total {
                                budget.exhausted = true;
                                return Ok(BoundedSideLoad::BudgetExhausted);
                            }
                            return Ok(BoundedSideLoad::TooLarge);
                        };
                        read_so_far = read_so_far.saturating_add(bytes.len());
                        budget.remaining_total = budget.remaining_total.saturating_sub(bytes.len());
                        side_contents.push(bytes);
                    }
                    None => side_contents.push(Vec::new()),
                }
            }
            let contents = Merge::from_vec(side_contents);
            let mut writer = BoundedVecWriter::new(budget.per_side_cap);
            match materialize_merge_result(&contents, labels, &mut writer, mat_opts) {
                Ok(()) => {
                    let _ = writer.flush();
                }
                Err(_) if writer.exceeded => return Ok(BoundedSideLoad::TooLarge),
                Err(err) => {
                    return Err(super::engine::backend_status(
                        "materialize diff conflict",
                        err,
                    ));
                }
            }
            Ok(BoundedSideLoad::Loaded {
                is_binary: false,
                contents: writer.buf,
            })
        }
    }
}

fn write_git_diff_header(
    out: &mut String,
    path_str: &str,
    left_mode: Option<&str>,
    left_hash: &str,
    right_mode: Option<&str>,
    right_hash: &str,
) -> bool {
    if left_mode.is_none() && right_mode.is_none() {
        return false;
    }
    let _ = writeln!(out, "diff --git a/{path_str} b/{path_str}");
    match (left_mode, right_mode) {
        (None, Some(rm)) => {
            let _ = writeln!(out, "new file mode {rm}");
            let _ = writeln!(out, "index {left_hash}..{right_hash}");
            let _ = writeln!(out, "--- /dev/null");
            let _ = writeln!(out, "+++ b/{path_str}");
        }
        (Some(lm), None) => {
            let _ = writeln!(out, "deleted file mode {lm}");
            let _ = writeln!(out, "index {left_hash}..{right_hash}");
            let _ = writeln!(out, "--- a/{path_str}");
            let _ = writeln!(out, "+++ /dev/null");
        }
        (Some(lm), Some(rm)) => {
            if lm != rm {
                let _ = writeln!(out, "old mode {lm}");
                let _ = writeln!(out, "new mode {rm}");
            }
            let _ = writeln!(out, "index {left_hash}..{right_hash}");
            let _ = writeln!(out, "--- a/{path_str}");
            let _ = writeln!(out, "+++ b/{path_str}");
        }
        (None, None) => unreachable!("checked above"),
    }
    true
}

#[allow(clippy::too_many_arguments)]
async fn render_tree_diff(
    repo: &dyn Repo,
    from_tree: &MergedTree,
    to_tree: &MergedTree,
    matcher: &dyn Matcher,
    mode: DiffFormatMode,
    out: &mut String,
    max_bytes: usize,
    budget: &mut DiffInputBudget,
) -> Result<(), tonic::Status> {
    if out.len() > max_bytes || budget.is_exhausted() {
        return Ok(());
    }
    let store = repo.store();
    let server_backend = store.backend_impl::<ServerBackend>();
    let mat_opts = ConflictMaterializeOptions {
        marker_style: ConflictMarkerStyle::Diff,
        marker_len: None,
        merge: store.merge_options().clone(),
    };
    let mut stream = from_tree.diff(to_tree, matcher);
    let (mut stat_files, mut stat_added, mut stat_removed) = (0usize, 0usize, 0usize);

    while let Some(entry) = stream.next().await {
        if out.len() > max_bytes || budget.is_exhausted() {
            break;
        }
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
                let Some(before_plan) = DiffSidePlan::from_value(values.before, from_tree.labels())
                else {
                    continue;
                };
                let Some(after_plan) = DiffSidePlan::from_value(values.after, to_tree.labels())
                else {
                    continue;
                };
                let left_mode = before_plan.mode();
                let right_mode = after_plan.mode();
                let left_hash = before_plan.short_hash();
                let right_hash = after_plan.short_hash();

                // Mode-only change on an identical blob needs zero blob reads.
                let identical_file_id = matches!(
                    (&before_plan, &after_plan),
                    (DiffSidePlan::File { id: l, .. }, DiffSidePlan::File { id: r, .. }) if l == r
                );
                if identical_file_id {
                    if mode == DiffFormatMode::Stat {
                        stat_files += 1;
                        let _ = writeln!(out, "{path_str} | 0 (+0, -0)");
                    } else {
                        write_git_diff_header(
                            out,
                            &path_str,
                            left_mode,
                            &left_hash,
                            right_mode,
                            &right_hash,
                        );
                    }
                    continue;
                }

                if let Some(sb) = server_backend {
                    let mut unique_ids = Vec::new();
                    let mut seen = HashSet::new();
                    before_plan.collect_file_ids(&mut unique_ids, &mut seen);
                    after_plan.collect_file_ids(&mut unique_ids, &mut seen);
                    if !unique_ids.is_empty() {
                        let sizes = sb.get_file_sizes(&unique_ids).await.map_err(backend_err)?;
                        let per_side = budget.per_side_cap as u64;
                        let (before_known, before_oversized) =
                            before_plan.known_bytes_and_oversized(&sizes, per_side);
                        let (after_known, after_oversized) =
                            after_plan.known_bytes_and_oversized(&sizes, per_side);
                        if before_oversized || after_oversized {
                            if mode == DiffFormatMode::Stat {
                                stat_files += 1;
                                let _ = writeln!(out, "{path_str} | (too large to diff)");
                            } else if write_git_diff_header(
                                out,
                                &path_str,
                                left_mode,
                                &left_hash,
                                right_mode,
                                &right_hash,
                            ) && out.len() <= max_bytes
                            {
                                let _ = writeln!(out, "File too large to diff");
                            }
                            continue;
                        }
                        let pair_known = before_known.saturating_add(after_known);
                        if pair_known > budget.remaining_total as u64 {
                            budget.exhausted = true;
                            if out.len() <= max_bytes {
                                let _ = writeln!(
                                    out,
                                    "... (diff truncated: input byte limit exceeded)"
                                );
                            }
                            break;
                        }
                    }
                }

                let left =
                    load_diff_side(store, &entry.path, &before_plan, &mat_opts, budget).await?;
                let (left_is_binary, left_contents) = match left {
                    BoundedSideLoad::Loaded {
                        is_binary,
                        contents,
                    } => (is_binary, contents),
                    BoundedSideLoad::TooLarge => {
                        if mode == DiffFormatMode::Stat {
                            stat_files += 1;
                            let _ = writeln!(out, "{path_str} | (too large to diff)");
                        } else if write_git_diff_header(
                            out,
                            &path_str,
                            left_mode,
                            &left_hash,
                            right_mode,
                            &right_hash,
                        ) && out.len() <= max_bytes
                        {
                            let _ = writeln!(out, "File too large to diff");
                        }
                        continue;
                    }
                    BoundedSideLoad::BudgetExhausted => {
                        if out.len() <= max_bytes {
                            let _ =
                                writeln!(out, "... (diff truncated: input byte limit exceeded)");
                        }
                        break;
                    }
                };
                let right =
                    load_diff_side(store, &entry.path, &after_plan, &mat_opts, budget).await?;
                let (right_is_binary, right_contents) = match right {
                    BoundedSideLoad::Loaded {
                        is_binary,
                        contents,
                    } => (is_binary, contents),
                    BoundedSideLoad::TooLarge => {
                        if mode == DiffFormatMode::Stat {
                            stat_files += 1;
                            let _ = writeln!(out, "{path_str} | (too large to diff)");
                        } else if write_git_diff_header(
                            out,
                            &path_str,
                            left_mode,
                            &left_hash,
                            right_mode,
                            &right_hash,
                        ) && out.len() <= max_bytes
                        {
                            let _ = writeln!(out, "File too large to diff");
                        }
                        continue;
                    }
                    BoundedSideLoad::BudgetExhausted => {
                        if out.len() <= max_bytes {
                            let _ =
                                writeln!(out, "... (diff truncated: input byte limit exceeded)");
                        }
                        break;
                    }
                };

                if mode == DiffFormatMode::Stat {
                    stat_files += 1;
                    if left_is_binary || right_is_binary {
                        let _ = writeln!(out, "{path_str} | Bin");
                    } else {
                        let hunks = unified_diff_hunks(
                            Diff::new(
                                left_contents.as_slice().into(),
                                right_contents.as_slice().into(),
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
                        stat_added += file_add;
                        stat_removed += file_rem;
                        let _ = writeln!(
                            out,
                            "{path_str} | {} (+{file_add}, -{file_rem})",
                            file_add + file_rem
                        );
                    }
                    if out.len() > max_bytes {
                        break;
                    }
                    continue;
                }

                if !write_git_diff_header(
                    out,
                    &path_str,
                    left_mode,
                    &left_hash,
                    right_mode,
                    &right_hash,
                ) {
                    continue;
                }
                if out.len() > max_bytes {
                    break;
                }
                if left_is_binary || right_is_binary {
                    let _ = writeln!(out, "Binary files differ");
                    continue;
                }
                let hunks = unified_diff_hunks(
                    Diff::new(
                        left_contents.as_slice().into(),
                        right_contents.as_slice().into(),
                    ),
                    3,
                    LineCompareMode::Exact,
                );
                for hunk in hunks {
                    if out.len() > max_bytes {
                        break;
                    }
                    let l_len = hunk.left_line_range.len();
                    let r_len = hunk.right_line_range.len();
                    let l_start = hunk.left_line_range.start + usize::from(l_len != 0);
                    let r_start = hunk.right_line_range.start + usize::from(r_len != 0);
                    let _ = writeln!(out, "@@ -{l_start},{l_len} +{r_start},{r_len} @@");
                    for (line_type, tokens) in hunk.lines {
                        if out.len() > max_bytes {
                            break;
                        }
                        out.push(match line_type {
                            DiffLineType::Context => ' ',
                            DiffLineType::Removed => '-',
                            DiffLineType::Added => '+',
                        });
                        let mut ended_with_nl = false;
                        for (_, bytes) in tokens {
                            let remaining_plus_one =
                                max_bytes.saturating_add(1).saturating_sub(out.len());
                            if remaining_plus_one == 0 {
                                break;
                            }
                            let take = bytes.len().min(remaining_plus_one.saturating_add(4));
                            let slice = &bytes[..take];
                            ended_with_nl = take == bytes.len() && slice.ends_with(b"\n");
                            out.push_str(&String::from_utf8_lossy(slice));
                            if out.len() > max_bytes {
                                break;
                            }
                        }
                        if out.len() > max_bytes {
                            break;
                        }
                        if !ended_with_nl {
                            out.push_str("\n\\ No newline at end of file\n");
                        }
                    }
                }
            }
        }
    }
    if mode == DiffFormatMode::Stat && out.len() <= max_bytes && !budget.is_exhausted() {
        let _ = writeln!(
            out,
            "{stat_files} files changed, {stat_added} insertions(+), {stat_removed} deletions(-)"
        );
    }
    Ok(())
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

impl ParsedQuery {
    /// Parses and validates a `Query` command and its arguments before any repository load or
    /// foreign-commit indexing runs.
    pub(crate) fn parse(
        command: &str,
        args: &[String],
        max_bytes: i64,
    ) -> Result<Self, tonic::Status> {
        let cap = effective_output_cap(max_bytes)?;
        let normalized_cmd = command.trim();
        let (effective_cmd, effective_args): (&str, &[String]) =
            if normalized_cmd == "op" && args.first().map(String::as_str) == Some("log") {
                ("op log", &args[1..])
            } else {
                (normalized_cmd, args)
            };

        let kind = match effective_cmd {
            "status" | "st" => ParsedQueryKind::Status,
            "diff" => parse_diff_args(effective_args)?,
            "log" => parse_log_args(effective_args)?,
            "show" => parse_show_args(effective_args)?,
            "op log" | "op-log" => parse_op_log_args(effective_args)?,
            "evolog" | "obslog" => parse_evolog_args(effective_args)?,
            "resolve" => parse_resolve_args(effective_args)?,
            "revset" | "resolve-revset" => ParsedQueryKind::Revset {
                expr: effective_args.first().cloned(),
            },
            other => {
                return Err(tonic::Status::invalid_argument(format!(
                    "unsupported Query command {other:?}; supported commands: status, diff, log, \
                     show, op log, evolog, resolve, revset"
                )));
            }
        };
        Ok(Self {
            max_bytes: cap,
            kind,
        })
    }

    /// Returns only the revset-bearing arguments of this query, excluding non-revset commands
    /// (`status`, `op log`), paths, limits, flags, and `--template` values.
    pub(crate) fn revset_args(&self) -> Vec<&str> {
        match &self.kind {
            ParsedQueryKind::Status | ParsedQueryKind::OpLog { .. } => Vec::new(),
            ParsedQueryKind::Diff {
                revisions,
                from_rev,
                to_rev,
                ..
            } => {
                let mut out: Vec<&str> = revisions.iter().map(String::as_str).collect();
                if let Some(f) = from_rev.as_deref() {
                    out.push(f);
                }
                if let Some(t) = to_rev.as_deref() {
                    out.push(t);
                }
                out
            }
            ParsedQueryKind::Log { revisions, .. } => {
                revisions.iter().map(String::as_str).collect()
            }
            ParsedQueryKind::Show { rev, .. }
            | ParsedQueryKind::Evolog { rev, .. }
            | ParsedQueryKind::Resolve { rev, .. } => rev.as_deref().into_iter().collect(),
            ParsedQueryKind::Revset { expr } => expr.as_deref().into_iter().collect(),
        }
    }

    /// Executes this parsed query against a repository snapshot using the default diff-input
    /// byte budget.
    pub(crate) async fn execute(
        self,
        repo: &dyn Repo,
        workspace_name: &WorkspaceName,
        wc_commit: &Commit,
    ) -> Result<QueryExecutionResult, tonic::Status> {
        self.execute_with_diff_budget(repo, workspace_name, wc_commit, DiffInputBudget::default())
            .await
    }

    /// Executes this parsed query against a repository snapshot with an explicit diff-input
    /// byte budget.
    pub(crate) async fn execute_with_diff_budget(
        self,
        repo: &dyn Repo,
        workspace_name: &WorkspaceName,
        wc_commit: &Commit,
        mut diff_budget: DiffInputBudget,
    ) -> Result<QueryExecutionResult, tonic::Status> {
        let cap = self.max_bytes;
        let (raw_output, exit_code, resolved_commit_ids) = match self.kind {
            ParsedQueryKind::Status => query_status(repo, wc_commit, cap, &mut diff_budget).await?,
            ParsedQueryKind::Diff {
                revisions,
                from_rev,
                to_rev,
                mode,
                paths,
            } => {
                query_diff(
                    repo,
                    workspace_name,
                    wc_commit,
                    revisions,
                    from_rev,
                    to_rev,
                    mode,
                    paths,
                    cap,
                    &mut diff_budget,
                )
                .await?
            }
            ParsedQueryKind::Log {
                revisions,
                limit,
                no_graph,
                template,
                show_summary,
                show_patch,
                paths,
            } => {
                query_log(
                    repo,
                    workspace_name,
                    wc_commit,
                    revisions,
                    limit,
                    no_graph,
                    template,
                    show_summary,
                    show_patch,
                    paths,
                    cap,
                    &mut diff_budget,
                )
                .await?
            }
            ParsedQueryKind::Show {
                rev,
                mode,
                no_patch,
            } => {
                query_show(
                    repo,
                    workspace_name,
                    rev,
                    mode,
                    no_patch,
                    cap,
                    &mut diff_budget,
                )
                .await?
            }
            ParsedQueryKind::OpLog { limit, no_graph } => {
                query_op_log(repo, limit, no_graph, cap).await?
            }
            ParsedQueryKind::Evolog {
                rev,
                limit,
                show_patch,
                no_graph,
            } => {
                query_evolog(
                    repo,
                    workspace_name,
                    rev,
                    limit,
                    show_patch,
                    no_graph,
                    cap,
                    &mut diff_budget,
                )
                .await?
            }
            ParsedQueryKind::Resolve { rev, paths } => {
                query_resolve(repo, workspace_name, rev, paths, cap).await?
            }
            ParsedQueryKind::Revset { expr } => {
                let expr_str = expr.as_deref().unwrap_or("@");
                let commits =
                    evaluate_commits_bounded(repo, workspace_name, expr_str, MAX_QUERY_LIST_LIMIT)
                        .await?;
                let hexes: Vec<String> = commits.iter().map(|c| c.id().hex()).collect();
                let body = hexes.iter().map(|h| format!("{h}\n")).collect::<String>();
                (body, 0, hexes)
            }
        };
        let (output, text_truncated) = cap_utf8_output(raw_output, cap);
        Ok(QueryExecutionResult {
            output,
            exit_code,
            resolved_commit_ids,
            truncated: text_truncated || diff_budget.is_exhausted(),
        })
    }
}

fn parse_diff_args(args: &[String]) -> Result<ParsedQueryKind, tonic::Status> {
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
    if (from_rev.is_some() || to_rev.is_some()) && !revisions.is_empty() {
        return Err(tonic::Status::invalid_argument(
            "cannot combine -r/--revisions with --from/--to in diff",
        ));
    }
    build_path_matcher(&paths)?;
    Ok(ParsedQueryKind::Diff {
        revisions,
        from_rev,
        to_rev,
        mode,
        paths,
    })
}

fn parse_log_args(args: &[String]) -> Result<ParsedQueryKind, tonic::Status> {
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
                "-T" | "--template" => {
                    let tmpl = flag_value(args, &mut i, "a template")?;
                    if tmpl.len() > MAX_QUERY_TEMPLATE_BYTES {
                        return Err(tonic::Status::invalid_argument(format!(
                            "template exceeds maximum length of {MAX_QUERY_TEMPLATE_BYTES} bytes"
                        )));
                    }
                    template = Some(tmpl);
                }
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
    build_path_matcher(&paths)?;
    Ok(ParsedQueryKind::Log {
        revisions,
        limit,
        no_graph,
        template,
        show_summary,
        show_patch,
        paths,
    })
}

fn parse_show_args(args: &[String]) -> Result<ParsedQueryKind, tonic::Status> {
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
    Ok(ParsedQueryKind::Show {
        rev,
        mode,
        no_patch,
    })
}

fn parse_op_log_args(args: &[String]) -> Result<ParsedQueryKind, tonic::Status> {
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
    Ok(ParsedQueryKind::OpLog { limit, no_graph })
}

fn parse_evolog_args(args: &[String]) -> Result<ParsedQueryKind, tonic::Status> {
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
    Ok(ParsedQueryKind::Evolog {
        rev,
        limit,
        show_patch,
        no_graph,
    })
}

fn parse_resolve_args(args: &[String]) -> Result<ParsedQueryKind, tonic::Status> {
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
    build_path_matcher(&paths)?;
    Ok(ParsedQueryKind::Resolve { rev, paths })
}

async fn query_status(
    repo: &dyn Repo,
    wc_commit: &Commit,
    max_bytes: usize,
    diff_budget: &mut DiffInputBudget,
) -> Result<QueryOutput, tonic::Status> {
    let mut out = String::new();
    let parent_tree = wc_commit
        .parent_tree(repo.index())
        .await
        .map_err(backend_err)?;
    let wc_tree = wc_commit.tree();
    let mut summary = String::new();
    render_tree_diff(
        repo,
        &parent_tree,
        &wc_tree,
        &EverythingMatcher,
        DiffFormatMode::Summary,
        &mut summary,
        max_bytes,
        diff_budget,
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
    if wc_tree.has_conflict() && out.len() <= max_bytes {
        let _ = writeln!(out, "There are unresolved conflicts at these paths:");
        let mut conflicts = wc_tree.conflicts();
        while let Some((path, res)) = conflicts.next().await {
            if out.len() > max_bytes {
                break;
            }
            res.map_err(backend_err)?;
            let _ = writeln!(out, "{}", path.as_internal_file_string());
        }
    }
    Ok((out, 0, vec![wc_commit.id().hex()]))
}

#[allow(clippy::too_many_arguments)]
async fn query_diff(
    repo: &dyn Repo,
    workspace_name: &WorkspaceName,
    wc_commit: &Commit,
    revisions: Vec<String>,
    from_rev: Option<String>,
    to_rev: Option<String>,
    mode: DiffFormatMode,
    paths: Vec<String>,
    max_bytes: usize,
    diff_budget: &mut DiffInputBudget,
) -> Result<QueryOutput, tonic::Status> {
    let matcher = build_path_matcher(&paths)?;

    if from_rev.is_some() || to_rev.is_some() {
        let from_c =
            evaluate_single_commit(repo, workspace_name, from_rev.as_deref().unwrap_or("@"))
                .await?;
        let to_c =
            evaluate_single_commit(repo, workspace_name, to_rev.as_deref().unwrap_or("@")).await?;
        let mut text = String::new();
        render_tree_diff(
            repo,
            &from_c.tree(),
            &to_c.tree(),
            matcher.as_ref(),
            mode,
            &mut text,
            max_bytes,
            diff_budget,
        )
        .await?;
        let mut resolved = vec![to_c.id().hex()];
        if from_c.id() != to_c.id() {
            resolved.insert(0, from_c.id().hex());
        }
        return Ok((text, 0, resolved));
    }

    if !revisions.is_empty() {
        let commits = evaluate_union_commits_bounded(
            repo,
            workspace_name,
            &revisions,
            Some(MAX_QUERY_LIST_LIMIT),
        )
        .await?;
        let mut out = String::new();
        let mut resolved = Vec::with_capacity(commits.len());
        for c in commits.iter().rev() {
            if out.len() > max_bytes || diff_budget.is_exhausted() {
                break;
            }
            resolved.push(c.id().hex());
            let p_tree = c.parent_tree(repo.index()).await.map_err(backend_err)?;
            render_tree_diff(
                repo,
                &p_tree,
                &c.tree(),
                matcher.as_ref(),
                mode,
                &mut out,
                max_bytes,
                diff_budget,
            )
            .await?;
        }
        return Ok((out, 0, resolved));
    }

    let parent_tree = wc_commit
        .parent_tree(repo.index())
        .await
        .map_err(backend_err)?;
    let mut text = String::new();
    render_tree_diff(
        repo,
        &parent_tree,
        &wc_commit.tree(),
        matcher.as_ref(),
        mode,
        &mut text,
        max_bytes,
        diff_budget,
    )
    .await?;
    Ok((text, 0, vec![wc_commit.id().hex()]))
}

#[allow(clippy::too_many_arguments)]
async fn query_log(
    repo: &dyn Repo,
    workspace_name: &WorkspaceName,
    wc_commit: &Commit,
    mut revisions: Vec<String>,
    limit: Option<usize>,
    no_graph: bool,
    template: Option<String>,
    show_summary: bool,
    show_patch: bool,
    paths: Vec<String>,
    max_bytes: usize,
    diff_budget: &mut DiffInputBudget,
) -> Result<QueryOutput, tonic::Status> {
    if revisions.is_empty() {
        revisions.push("all()".to_string());
    }
    let matcher = build_path_matcher(&paths)?;
    let max_items = limit.unwrap_or(DEFAULT_LOG_LIMIT).min(MAX_QUERY_LIST_LIMIT);
    let stream_cap = if paths.is_empty() {
        Some(max_items)
    } else {
        Some(MAX_QUERY_LIST_LIMIT)
    };
    let commits =
        evaluate_union_commits_bounded(repo, workspace_name, &revisions, stream_cap).await?;

    let mut out = String::new();
    let mut resolved = Vec::new();
    for commit in commits {
        if resolved.len() >= max_items || out.len() > max_bytes || diff_budget.is_exhausted() {
            break;
        }
        if !paths.is_empty() {
            let p_tree = commit
                .parent_tree(repo.index())
                .await
                .map_err(backend_err)?;
            let mut stream = p_tree.diff(&commit.tree(), matcher.as_ref());
            match stream.next().await {
                None => continue,
                Some(entry) => {
                    entry.values.map_err(backend_err)?;
                }
            }
        }
        resolved.push(commit.id().hex());
        if let Some(ref tmpl) = template {
            render_simple_template(&mut out, tmpl, &commit, max_bytes);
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
        if (show_summary || show_patch) && out.len() <= max_bytes && !diff_budget.is_exhausted() {
            let p_tree = commit
                .parent_tree(repo.index())
                .await
                .map_err(backend_err)?;
            let mode = if show_patch {
                DiffFormatMode::GitUnified
            } else {
                DiffFormatMode::Summary
            };
            render_tree_diff(
                repo,
                &p_tree,
                &commit.tree(),
                matcher.as_ref(),
                mode,
                &mut out,
                max_bytes,
                diff_budget,
            )
            .await?;
        }
    }
    Ok((out, 0, resolved))
}

/// Appends `s` into `out` while keeping `out.len()` bounded near `max_bytes + 1` (rounded up to a
/// UTF-8 character boundary so `cap_utf8_output` accurately detects truncation). Returns `true`
/// when `out.len() <= max_bytes` after appending.
fn push_bounded(out: &mut String, s: &str, max_bytes: usize) -> bool {
    if out.len() > max_bytes {
        return false;
    }
    let target = max_bytes.saturating_add(1);
    if out.len().saturating_add(s.len()) <= target {
        out.push_str(s);
        return out.len() <= max_bytes;
    }
    let need = target.saturating_sub(out.len());
    let mut end = need.min(s.len());
    while end < s.len() && !s.is_char_boundary(end) {
        end += 1;
    }
    out.push_str(&s[..end]);
    false
}

fn render_simple_template(out: &mut String, tmpl: &str, commit: &Commit, max_bytes: usize) {
    let commit_hex = commit.id().hex();
    let change_id = encode_reverse_hex(commit.change_id().as_bytes());
    match tmpl.trim() {
        "commit_id" => {
            push_bounded(out, &commit_hex, max_bytes);
        }
        "commit_id ++ \"\\n\"" => {
            if push_bounded(out, &commit_hex, max_bytes) {
                push_bounded(out, "\n", max_bytes);
            }
        }
        "change_id" => {
            push_bounded(out, &change_id, max_bytes);
        }
        "change_id ++ \"\\n\"" => {
            if push_bounded(out, &change_id, max_bytes) {
                push_bounded(out, "\n", max_bytes);
            }
        }
        "description" => {
            push_bounded(out, commit.description(), max_bytes);
        }
        _ => {
            let mut rest = tmpl;
            let mut ended_with_nl = false;
            while !rest.is_empty() && out.len() <= max_bytes {
                if let Some(after) = rest.strip_prefix("\\n") {
                    push_bounded(out, "\n", max_bytes);
                    ended_with_nl = true;
                    rest = after;
                } else if let Some(after) = rest.strip_prefix("commit_id") {
                    push_bounded(out, &commit_hex, max_bytes);
                    ended_with_nl = false;
                    rest = after;
                } else if let Some(after) = rest.strip_prefix("change_id") {
                    push_bounded(out, &change_id, max_bytes);
                    ended_with_nl = false;
                    rest = after;
                } else if let Some(after) = rest.strip_prefix("description") {
                    let desc = commit.description();
                    push_bounded(out, desc, max_bytes);
                    if !desc.is_empty() {
                        ended_with_nl = desc.ends_with('\n');
                    }
                    rest = after;
                } else {
                    let next_ch = rest.chars().next().expect("rest is non-empty");
                    let mut lit_end = next_ch.len_utf8();
                    while lit_end < rest.len() {
                        let b = rest.as_bytes()[lit_end];
                        if b == b'\\' || b == b'c' || b == b'd' {
                            break;
                        }
                        lit_end += 1;
                    }
                    let lit = &rest[..lit_end];
                    push_bounded(out, lit, max_bytes);
                    ended_with_nl = lit.ends_with('\n');
                    rest = &rest[lit_end..];
                }
            }
            if !ended_with_nl && out.len() <= max_bytes {
                push_bounded(out, "\n", max_bytes);
            }
        }
    }
}

async fn query_show(
    repo: &dyn Repo,
    workspace_name: &WorkspaceName,
    rev: Option<String>,
    mode: DiffFormatMode,
    no_patch: bool,
    max_bytes: usize,
    diff_budget: &mut DiffInputBudget,
) -> Result<QueryOutput, tonic::Status> {
    let commit =
        evaluate_single_commit(repo, workspace_name, rev.as_deref().unwrap_or("@")).await?;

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
    if !no_patch && out.len() <= max_bytes && !diff_budget.is_exhausted() {
        let p_tree = commit
            .parent_tree(repo.index())
            .await
            .map_err(backend_err)?;
        render_tree_diff(
            repo,
            &p_tree,
            &commit.tree(),
            &EverythingMatcher,
            mode,
            &mut out,
            max_bytes,
            diff_budget,
        )
        .await?;
    }
    Ok((out, 0, vec![commit.id().hex()]))
}

async fn query_op_log(
    repo: &dyn Repo,
    limit: Option<usize>,
    no_graph: bool,
    max_bytes: usize,
) -> Result<QueryOutput, tonic::Status> {
    let max_ops = limit
        .unwrap_or(DEFAULT_LIST_LIMIT)
        .min(MAX_QUERY_LIST_LIMIT);
    let base_repo = repo.base_repo();
    let current_op_id = base_repo.op_id().clone();
    let mut stream = pin!(op_walk::walk_ancestors(std::slice::from_ref(
        base_repo.operation()
    )));
    let mut out = String::new();
    let mut count = 0usize;
    while let Some(op) = stream
        .try_next()
        .await
        .map_err(|e| super::engine::backend_status("op walk error", e))?
    {
        if count >= max_ops || out.len() > max_bytes {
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

#[allow(clippy::too_many_arguments)]
async fn query_evolog(
    repo: &dyn Repo,
    workspace_name: &WorkspaceName,
    rev: Option<String>,
    limit: Option<usize>,
    show_patch: bool,
    no_graph: bool,
    max_bytes: usize,
    diff_budget: &mut DiffInputBudget,
) -> Result<QueryOutput, tonic::Status> {
    let target =
        evaluate_single_commit(repo, workspace_name, rev.as_deref().unwrap_or("@")).await?;
    let start_ids: Vec<CommitId> = vec![target.id().clone()];
    let mut stream = pin!(walk_predecessors(repo.base_repo(), &start_ids));
    let mut out = String::new();
    let mut resolved = Vec::new();
    let max_items = limit
        .unwrap_or(DEFAULT_LIST_LIMIT)
        .min(MAX_QUERY_LIST_LIMIT);
    while let Some(entry) = stream
        .try_next()
        .await
        .map_err(|e| super::engine::backend_status("evolog error", e))?
    {
        if resolved.len() >= max_items || out.len() > max_bytes || diff_budget.is_exhausted() {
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
        if show_patch && out.len() <= max_bytes && !diff_budget.is_exhausted() {
            let p_tree = entry
                .commit
                .parent_tree(repo.index())
                .await
                .map_err(backend_err)?;
            render_tree_diff(
                repo,
                &p_tree,
                &entry.commit.tree(),
                &EverythingMatcher,
                DiffFormatMode::GitUnified,
                &mut out,
                max_bytes,
                diff_budget,
            )
            .await?;
        }
    }
    Ok((out, 0, resolved))
}

async fn query_resolve(
    repo: &dyn Repo,
    workspace_name: &WorkspaceName,
    rev: Option<String>,
    paths: Vec<String>,
    max_bytes: usize,
) -> Result<QueryOutput, tonic::Status> {
    let commit =
        evaluate_single_commit(repo, workspace_name, rev.as_deref().unwrap_or("@")).await?;
    let matcher = build_path_matcher(&paths)?;
    let tree = commit.tree();
    let mut out = String::new();
    let mut found = 0usize;
    let mut conflicts = tree.conflicts_matching(matcher.as_ref());
    while let Some((path, res)) = conflicts.next().await {
        if out.len() > max_bytes {
            break;
        }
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

#[cfg(test)]
mod tests {
    use jj_lib::backend::{CopyId, FileId, MillisSinceEpoch, SymlinkId, Timestamp, TreeValue};
    use jj_lib::conflict_labels::ConflictLabels;
    use jj_lib::merge::Merge;

    use super::{DiffSidePlan, format_timestamp};

    fn file(hex: &'static str) -> Option<TreeValue> {
        Some(TreeValue::File {
            id: FileId::from_hex(hex),
            executable: false,
            copy_id: CopyId::placeholder(),
        })
    }

    #[test]
    fn format_timestamp_uses_the_commit_offset() {
        let ts = |millis, tz_offset| Timestamp {
            timestamp: MillisSinceEpoch(millis),
            tz_offset,
        };
        assert_eq!(format_timestamp(&ts(0, 90)), "1970-01-01 01:30:00 +01:30");
        assert_eq!(
            format_timestamp(&ts(1_700_000_000_123, -300)),
            "2023-11-14 17:13:20 -05:00"
        );
        // An offset jiff cannot represent falls back to raw milliseconds.
        assert_eq!(format_timestamp(&ts(42, i32::MAX)), "42ms");
    }

    /// A file conflict whose non-file terms cancel out (here a symlink that is both added and
    /// removed) is diffed as a file conflict over the remaining file sides, matching jj's
    /// `to_file_id_merge` semantics, rather than as an opaque `OtherConflict`.
    #[test]
    fn diff_side_plan_ignores_canceled_non_file_terms() {
        let symlink = Some(TreeValue::Symlink(SymlinkId::from_hex("ff")));
        let value = Merge::from_vec(vec![
            file("01"),
            symlink.clone(),
            symlink,
            file("02"),
            file("03"),
        ]);
        match DiffSidePlan::from_value(value, &ConflictLabels::unlabeled()) {
            Some(DiffSidePlan::FileConflict {
                ids, executable, ..
            }) => {
                assert_eq!(
                    ids,
                    Merge::from_vec(vec![
                        Some(FileId::from_hex("01")),
                        Some(FileId::from_hex("02")),
                        Some(FileId::from_hex("03")),
                    ])
                );
                assert_eq!(executable, Some(false));
            }
            Some(DiffSidePlan::OtherConflict { .. }) => {
                panic!("canceled symlink terms must not make this an OtherConflict")
            }
            _ => panic!("expected a file conflict"),
        }
    }

    /// A symlink that does not cancel out still makes the conflict an `OtherConflict`.
    #[test]
    fn diff_side_plan_keeps_uncanceled_non_file_terms_as_other_conflict() {
        let symlink = Some(TreeValue::Symlink(SymlinkId::from_hex("ff")));
        let value = Merge::from_vec(vec![file("01"), file("02"), symlink]);
        assert!(matches!(
            DiffSidePlan::from_value(value, &ConflictLabels::unlabeled()),
            Some(DiffSidePlan::OtherConflict { .. })
        ));
    }
}
