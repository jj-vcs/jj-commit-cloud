#!/usr/bin/env bash
# Copyright 2026 Google LLC
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     https://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# Checks a repository imported with `jj cc import-git` against its Git source.
#
# The script exports the repository from the server with `jj cc export-git` into a temporary
# bare Git repository and compares the commits reachable from the source refs with every
# commit reachable in the export. git_bridge keeps Git SHA-1 ids, and a commit id covers its
# whole tree (paths, bytes, modes, symlink targets), so equal commit sets prove equal contents.
#
# On a mismatch it reports the oldest commits that differ: a commit whose contents changed is
# paired with the exported commit that has the same parents, author, committer and subject, and
# the first differing paths are listed; a commit with no such pair is reported as missing.
#
# Limitations: a bug that makes import and export wrong in the same way passes. The export
# writes only local bookmarks, so compare against the source refs that became local bookmarks
# (the default, `--branches`). The importer skips non-UTF-8 ref names and rejects legacy file
# modes such as 100664, so a source with either differs by design.
#
# Requires bash 4 or later and Git 2.31 or later.
#
# Exit status: 0 when the commit sets match, 1 on a mismatch or a failed export, 2 on bad usage.
#
# main() lists the steps; each step is a function below it.

set -euo pipefail
export LC_ALL=C

# Read the repositories the way git_bridge does (see `git_command` in
# lib/src/git_bridge/git_repo.rs): no inherited repository overrides and no replace refs, so
# neither side sees refs or objects the importer did not. Global and system config stay on,
# so `safe.directory` still admits a source owned by another user.
unset GIT_DIR GIT_WORK_TREE GIT_COMMON_DIR GIT_INDEX_FILE GIT_OBJECT_DIRECTORY \
  GIT_ALTERNATE_OBJECT_DIRECTORIES GIT_NAMESPACE GIT_SHALLOW_FILE GIT_REPLACE_REF_BASE \
  GIT_CONFIG_PARAMETERS GIT_CONFIG_COUNT
export GIT_NO_REPLACE_OBJECTS=1
# Only the jj export needs the server credential; keep it out of every git process.
git() { env -u JJ_CC_AUTH_TOKEN git "$@"; }

main() {
  read_options "$@"
  check_source        # the source is a Git repository and every --ref is a commit in it
  find_jj             # as an absolute path, since the export runs in a temporary directory
  make_temp_dir       # removed when the script exits
  export_repository   # jj cc export-git --bare into $tmp/export.git
  list_commits        # the commits reachable on each side, sorted
  compare_commits     # exits 0 when both sides have the same commits
  report_mismatch     # names the oldest commits that differ, then exits 1
}

usage() {
  cat <<'EOF'
Usage: check-git-import.sh --source <git-repo> --server <url> --repo-id <id> [options]

Options:
  --source <path>      Git repository the import read from (working tree or .git directory)
  --server <url>       Commit Cloud server URL, for example http://127.0.0.1:8080
  --repo-id <id>       Commit Cloud repository the import wrote to
  --project-id <id>    Project of the repository (needs write credentials; omit for read-only)
  --ref <rev>          Source revision to compare; repeat for more (default: --branches)
  --jj <path>          jj binary with the `jj cc` commands (default: $JJ, then jj on PATH)
  --max-paths <n>      Differing paths listed per commit (default: 10)
  -h, --help           Show this help
EOF
}

die_usage() {
  echo "error: $*" >&2
  echo "Run with --help for usage." >&2
  exit 2
}

fail() {
  echo "FAIL: $*" >&2
  exit 1
}

((BASH_VERSINFO[0] >= 4)) || die_usage "bash 4 or later is required (this is $BASH_VERSION)"

source_dir=""
server=""
repo_id=""
project_id=""
refs=()
jj_bin="${JJ:-jj}"
max_paths=10

read_options() {
  while [[ $# -gt 0 ]]; do
    case "$1" in
      --source) source_dir="${2-}"; shift 2 || die_usage "--source needs a value" ;;
      --server) server="${2-}"; shift 2 || die_usage "--server needs a value" ;;
      --repo-id) repo_id="${2-}"; shift 2 || die_usage "--repo-id needs a value" ;;
      --project-id) project_id="${2-}"; shift 2 || die_usage "--project-id needs a value" ;;
      --ref) refs+=("${2-}"); shift 2 || die_usage "--ref needs a value" ;;
      --jj) jj_bin="${2-}"; shift 2 || die_usage "--jj needs a value" ;;
      --max-paths) max_paths="${2-}"; shift 2 || die_usage "--max-paths needs a value" ;;
      -h | --help) usage; exit 0 ;;
      *) die_usage "unknown argument: $1" ;;
    esac
  done

  [[ -n "$source_dir" ]] || die_usage "--source is required"
  [[ -n "$server" ]] || die_usage "--server is required"
  [[ -n "$repo_id" ]] || die_usage "--repo-id is required"
  [[ "$max_paths" =~ ^[0-9]+$ ]] || die_usage "--max-paths must be a number"
  [[ ${#refs[@]} -gt 0 ]] || refs=(--branches)
}

check_source() {
  src_git_dir="$(git -C "$source_dir" rev-parse --absolute-git-dir 2>&1)" ||
    die_usage "--source is not a usable Git repository: $source_dir: $src_git_dir"
  # A linked worktree's git dir has no objects of its own; --git-path follows its commondir.
  src_objects="$(git -C "$source_dir" rev-parse --path-format=absolute --git-path objects)" ||
    die_usage "Git 2.31 or later is required"

  local ref
  for ref in "${refs[@]}"; do
    if [[ "$ref" != -* ]]; then
      src_git rev-parse --verify --quiet "$ref^{commit}" >/dev/null ||
        die_usage "--ref $ref is not a commit in $source_dir"
    fi
  done
}

src_git() { git --git-dir "$src_git_dir" "$@"; }
exp_git() { git --git-dir "$export_git" "$@"; }

find_jj() {
  if [[ "$jj_bin" == */* ]]; then
    [[ -x "$jj_bin" ]] || die_usage "jj binary not found: $jj_bin (set --jj or JJ)"
    jj_bin="$(cd "$(dirname "$jj_bin")" && pwd)/$(basename "$jj_bin")"
  else
    jj_bin="$(command -v "$jj_bin")" || die_usage "jj binary not found: $jj_bin (set --jj or JJ)"
  fi
}

make_temp_dir() {
  tmp="$(mktemp -d "${TMPDIR:-/tmp}/check-git-import.XXXXXX")"
  trap 'rm -rf "$tmp"' EXIT
  tmp="$(cd "$tmp" && pwd)"
  export_git="$tmp/export.git"
}

export_repository() {
  local args=(cc export-git --bare --git-dir "$export_git" --server "$server" --repo-id "$repo_id")
  [[ -z "$project_id" ]] || args+=(--project-id "$project_id")
  echo "Exporting repository $repo_id from $server..."
  if ! (cd "$tmp" && "$jj_bin" "${args[@]}") >"$tmp/export.log" 2>&1; then
    echo "FAIL: jj cc export-git failed:" >&2
    sed 's/^/  /' "$tmp/export.log" >&2
    exit 1
  fi
  # Export warns about bookmarks and heads it leaves out; those commits are not compared.
  grep -iE '^(warning|note):' "$tmp/export.log" | sed 's/^/  export: /' >&2 || true
}

list_commits() {
  src_git rev-list "${refs[@]}" -- >"$tmp/source.unsorted" || fail "git rev-list failed on the source"
  sort "$tmp/source.unsorted" >"$tmp/source.txt"
  # rev-list --all fails on a repository without refs, so an empty export is checked first.
  if [[ -n "$(exp_git for-each-ref --count=1)" ]]; then
    exp_git rev-list --all >"$tmp/export.unsorted" || fail "git rev-list failed on the export"
    sort "$tmp/export.unsorted" >"$tmp/export.txt"
  else
    : >"$tmp/export.txt"
  fi

  source_count=$(count_lines "$tmp/source.txt")
  echo "Source commits (${refs[*]}): $source_count"
  echo "Exported commits: $(count_lines "$tmp/export.txt")"
  [[ "$source_count" -gt 0 ]] ||
    fail "no source commits are reachable from ${refs[*]} in $source_dir; nothing was compared"
}

count_lines() { wc -l <"$1" | tr -d ' '; }

compare_commits() {
  comm -23 "$tmp/source.txt" "$tmp/export.txt" >"$tmp/missing.txt"
  comm -13 "$tmp/source.txt" "$tmp/export.txt" >"$tmp/extra.txt"
  if [[ ! -s "$tmp/missing.txt" && ! -s "$tmp/extra.txt" ]]; then
    echo "OK: all $source_count commits match the Git source."
    exit 0
  fi
}

# Only the oldest differing commits matter: a descendant of a changed commit gets a new id just
# because its parent id changed.
report_mismatch() {
  oldest_commits "$tmp/missing.txt" "$src_git_dir" >"$tmp/missing_oldest.txt"
  oldest_commits "$tmp/extra.txt" "$export_git" >"$tmp/extra_oldest.txt"
  # Let the export repository read source objects, so diff-tree can compare trees across them.
  echo "$src_objects" >>"$export_git/objects/info/alternates" ||
    fail "cannot add the source objects as alternates of the export"

  echo "FAIL: the import does not match the Git source." >&2
  report_source_commits
  report_unexpected_exports
  local descendants
  descendants=$(($(count_lines "$tmp/missing.txt") - $(count_lines "$tmp/missing_oldest.txt")))
  if [[ "$descendants" -gt 0 ]]; then
    echo "  $descendants more source commits differ only through an ancestor." >&2
  fi
  exit 1
}

# A record per commit: the id, its parents, and a pairing key (parents, author, committer,
# subject). Fields are split on 0x1e, which, unlike a tab, `read` does not merge when a root
# commit has no parents; the key's own fields are split on 0x1f.
sep=$'\x1e'
key_sep=$'\x1f'

# Prints the records of the commits in the id file $1 that have no parent in the same file,
# reading them from the Git directory $2.
oldest_commits() {
  [[ -s "$1" ]] || return 0
  git --git-dir "$2" -c log.showSignature=false log --no-walk=unsorted --stdin \
    --format='%H%x1e%P%x1e%P%x1f%an%x1f%ae%x1f%at%x1f%cn%x1f%ce%x1f%ct%x1f%s' \
    <"$1" >"$1.records" || fail "git log failed on $2"
  awk -F "$sep" 'NR == FNR { set[$1] = 1; next }
    { n = split($2, p, " "); for (i = 1; i <= n; i++) if (p[i] in set) next; print }' \
    "$1" "$1.records"
}

# Exported commits paired with a source commit; report_unexpected_exports skips them.
declare -A paired_exports=()

# Each oldest source commit missing from the export: changed if an exported commit has the same
# pairing key, missing otherwise.
report_source_commits() {
  local -A export_by_key=()
  local id _parents key exported
  while IFS="$sep" read -r id _parents key; do
    export_by_key["$key"]="$id"
  done <"$tmp/extra_oldest.txt"

  while IFS="$sep" read -r id _parents key; do
    exported="${export_by_key[$key]-}"
    if [[ -z "$exported" ]]; then
      echo "  missing commit $id (${key##*"$key_sep"})" >&2
    else
      paired_exports["$exported"]=1
      echo "  commit $id (${key##*"$key_sep"}) differs: exported as $exported" >&2
      print_differing_paths "$id" "$exported"
    fi
  done <"$tmp/missing_oldest.txt"
}

print_differing_paths() {
  exp_git diff-tree -r --no-commit-id --no-renames --name-status "$1" "$2" >"$tmp/paths.txt" ||
    fail "git diff-tree failed for $1 and $2"
  if [[ ! -s "$tmp/paths.txt" ]]; then
    echo "    trees match; the commit headers differ" >&2
    return
  fi
  head -n "$max_paths" "$tmp/paths.txt" | sed 's/^/    /' >&2
  local path_count
  path_count=$(count_lines "$tmp/paths.txt")
  if [[ "$path_count" -gt "$max_paths" ]]; then
    echo "    ... and $((path_count - max_paths)) more paths" >&2
  fi
}

# Each oldest exported commit that is not reachable from the source refs and was not paired.
report_unexpected_exports() {
  local id _parents key
  while IFS="$sep" read -r id _parents key; do
    if [[ -z "${paired_exports[$id]-}" ]]; then
      echo "  unexpected exported commit $id (${key##*"$key_sep"}), not reachable from ${refs[*]}" >&2
    fi
  done <"$tmp/extra_oldest.txt"
}

main "$@"
