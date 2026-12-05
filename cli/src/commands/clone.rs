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

//! `jj server clone` command for attaching a new local workspace to a remote JJ Server repository.
//!
//! # Authority and Crash-Safety Ordering
//! Validates CLI arguments, optional `--project-id` binding, workspace-name uniqueness, and any
//! `-r` revset against the remote head before publishing any remote workspace operation or
//! `WorkspaceService` record. Initializes local `.jj/repo` metadata first, resolves `-r` (or the
//! default clone head) read-only, then publishes the workspace in a single transaction and
//! materializes the working copy. If a post-publish step fails, rollback verifies that the remote
//! workspace still points to this invocation's commit/operation before forgetting or deleting it,
//! so a failing clone never removes a concurrent clone's workspace.

use std::collections::HashSet;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use clap::Parser;
use jj_cli::cli_util::{CommandHelper, RevisionArg};
use jj_cli::command_error::{CommandError, cli_error, user_error};
use jj_cli::ui::Ui;
use jj_lib::backend::{BackendInitError, CommitId};
use jj_lib::commit::Commit;
use jj_lib::default_backend_factories::{
    default_submodule_store_initializer, default_workspace_store_initializer,
};
use jj_lib::local_working_copy::LocalWorkingCopyFactory;
use jj_lib::object_id::ObjectId as _;
use jj_lib::op_store::{OpStore as _, OperationId, RootOperationData};
use jj_lib::ref_name::{WorkspaceName, WorkspaceNameBuf};
use jj_lib::repo::{ReadonlyRepo, Repo as _};
use jj_lib::settings::UserSettings;
use jj_lib::signing_factory::signer_from_settings;
use jj_lib::store_factories::StoreInitializers;
use jj_lib::working_copy::WorkingCopyFactory as _;
use jj_lib::workspace::Workspace;
use jj_server_lib::backend::JjServerBackend;
use jj_server_lib::index_store::JjServerIndexStore;
use jj_server_lib::op_heads_store::JjServerOpHeadsStore;
use jj_server_lib::op_store::JjServerOpStore;
use jj_server_lib::working_copy::{JjServerWorkingCopy, JjServerWorkingCopyFactory};
use uuid::Uuid;

#[derive(Parser, Clone, Debug)]
pub struct ServerCloneArgs {
    /// Remote gRPC server URL (e.g. http://127.0.0.1:8080)
    #[arg(long)]
    pub server: String,

    /// Existing remote repository ID to clone
    pub repo_id: String,

    /// Destination directory for the cloned workspace (defaults to <repo_id>)
    pub destination: Option<String>,

    /// Optional shared project ID to verify against the remote repository (pass when cloning a
    /// multi-repo project to share local `jj-server-daemon` L1/L2 cache entries across repositories)
    #[arg(long)]
    pub project_id: Option<String>,

    /// Optional workspace identifier (defaults to a unique ws-<short_id>)
    #[arg(long)]
    pub workspace_name: Option<String>,

    /// Revision (commit ID, change ID, or revset) to check out on clone
    #[arg(short = 'r', long)]
    pub revision: Option<String>,

    /// Working copy implementation ("jj_server" syncs state to WorkspaceService, or "local")
    #[arg(long, default_value = "jj_server")]
    pub working_copy_type: String,
}

pub(crate) fn find_first_missing_ancestor(path: &Path) -> Option<PathBuf> {
    if path.exists() {
        return None;
    }
    let mut curr = path.to_path_buf();
    while let Some(parent) = curr.parent() {
        if parent.as_os_str().is_empty() || parent.exists() {
            break;
        }
        curr = parent.to_path_buf();
    }
    Some(curr)
}

fn cleanup_empty_ancestor_dirs(dest_path: &Path, first_created_dir: Option<&Path>) {
    if let Some(stop_at) = first_created_dir {
        let mut curr = dest_path.parent();
        while let Some(dir) = curr {
            if dir.as_os_str().is_empty() || !dir.starts_with(stop_at) {
                break;
            }
            if fs::remove_dir(dir).is_err() {
                break;
            }
            if dir == stop_at {
                break;
            }
            curr = dir.parent();
        }
    }
}

/// Atomically creates `dest_path` (after creating any missing parent directories), returning
/// `(created_dest, first_created_dir)` where `created_dest` is `true` only if this call created
/// `dest_path` via `fs::create_dir`.
pub(crate) fn create_workspace_dest_dir(
    dest_path: &Path,
    kind: &str,
) -> Result<(bool, Option<PathBuf>), CommandError> {
    let first_created_dir = find_first_missing_ancestor(dest_path);
    if let Some(parent) = dest_path.parent()
        && !parent.as_os_str().is_empty()
    {
        fs::create_dir_all(parent).map_err(|e| {
            user_error(format!(
                "Failed to create {kind} parent {}: {e}",
                parent.display()
            ))
        })?;
    }
    match fs::create_dir(dest_path) {
        Ok(()) => Ok((true, first_created_dir)),
        Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
            if !dest_path.is_dir() {
                return Err(user_error(format!(
                    "Failed to create {kind} {}: path already exists and is not a directory",
                    dest_path.display()
                )));
            }
            Ok((false, first_created_dir))
        }
        Err(e) => {
            cleanup_empty_ancestor_dirs(dest_path, first_created_dir.as_deref());
            Err(user_error(format!(
                "Failed to create {kind} {}: {e}",
                dest_path.display()
            )))
        }
    }
}

/// Cleans up directories atomically created by a failed `jj server init` or `jj server clone` without
/// deleting directories or `.jj` metadata owned by a pre-existing workspace or concurrent racer.
pub(crate) fn cleanup_failed_workspace_dirs(
    dest_path: &Path,
    created_dest: bool,
    created_dot_jj: bool,
    first_created_dir: Option<&Path>,
    remove_dest_recursively: bool,
) {
    if created_dest && created_dot_jj {
        if remove_dest_recursively {
            let _ = fs::remove_dir_all(dest_path);
        } else {
            let _ = fs::remove_dir_all(dest_path.join(".jj"));
            let _ = fs::remove_dir(dest_path);
        }
        cleanup_empty_ancestor_dirs(dest_path, first_created_dir);
    } else if created_dest {
        // Another process may already occupy `dest_path` (for example, it won `mkdir .jj`);
        // remove only if still empty.
        let _ = fs::remove_dir(dest_path);
        cleanup_empty_ancestor_dirs(dest_path, first_created_dir);
    } else if created_dot_jj {
        let _ = fs::remove_dir_all(dest_path.join(".jj"));
    }
}

pub(crate) async fn remote_workspace_exists(
    server_url: &str,
    repo_id: &str,
    ws_name: &str,
    allow_missing_repo: bool,
) -> Result<bool, CommandError> {
    let op_heads_store = JjServerOpHeadsStore::new(repo_id.to_string(), server_url.to_string());
    let op_store = JjServerOpStore::new(repo_id.to_string(), server_url.to_string());
    let heads = match op_heads_store.get_op_heads_without_reconciliation().await {
        Ok(heads) => heads,
        Err(jj_lib::op_heads_store::OpHeadsStoreError::Read(ref source))
            if allow_missing_repo && jj_server_lib::util::is_grpc_not_found(source.as_ref()) =>
        {
            return Ok(false);
        }
        Err(e) => {
            return Err(user_error(format!(
                "Failed to inspect remote repository '{repo_id}' on {server_url}: {e}"
            )));
        }
    };
    let ws_ref = WorkspaceName::new(ws_name);
    for head_id in heads {
        if head_id.as_bytes() == jj_server_common::ROOT_OPERATION_ID_BYTES {
            continue;
        }
        let op = op_store.read_operation(&head_id).await.map_err(|e| {
            user_error(format!(
                "Failed to read remote operation {} for repository '{repo_id}': {e}",
                head_id.hex()
            ))
        })?;
        let view = op_store.read_view(&op.view_id).await.map_err(|e| {
            user_error(format!(
                "Failed to read remote view {} for repository '{repo_id}': {e}",
                op.view_id.hex()
            ))
        })?;
        if view.wc_commit_ids.contains_key(ws_ref) {
            return Ok(true);
        }
    }
    Ok(false)
}

async fn delete_remote_workspace_records(
    server_url: &str,
    repo_id: &str,
    ws_name: &str,
    working_copy_type: &str,
    expected_wc_commit_id: &CommitId,
    expected_op_id: Option<&OperationId>,
) {
    if working_copy_type != JjServerWorkingCopy::name() {
        return;
    }
    let server_url = server_url.to_string();
    let repo_id = repo_id.to_string();
    let ws_name_del = ws_name.to_string();
    let expected_commit_bytes = expected_wc_commit_id.as_bytes().to_vec();
    let expected_op_bytes = expected_op_id.map(|id| id.as_bytes().to_vec());
    let _ = jj_server_lib::util::run_on_tokio(async move {
        let mut client = jj_server_lib::util::connect_workspace_client(server_url).await?;
        let existing = client
            .get_workspace(jj_server_common::workspace::GetWorkspaceRequest {
                repo_id: repo_id.clone(),
                workspace_name: ws_name_del.clone(),
            })
            .await?
            .into_inner()
            .workspace;
        let Some(ws) = existing else {
            return Ok(());
        };
        let matches_commit = !ws.commit_id.is_empty() && ws.commit_id == expected_commit_bytes;
        let matches_op = expected_op_bytes
            .as_deref()
            .is_some_and(|exp| !ws.operation_id.is_empty() && ws.operation_id == exp);
        if !matches_commit && !matches_op {
            return Ok(());
        }
        let _ = client
            .delete_workspace(jj_server_common::workspace::DeleteWorkspaceRequest {
                repo_id,
                workspace_name: ws_name_del,
            })
            .await;
        Ok(())
    })
    .await;
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn rollback_created_remote_workspace(
    repo: &Arc<ReadonlyRepo>,
    server_url: &str,
    repo_id: &str,
    ws_name: &str,
    working_copy_type: &str,
    reason: &str,
    expected_wc_commit_id: &CommitId,
    expected_op_id: Option<&OperationId>,
) {
    let ws_ref = WorkspaceName::new(ws_name);
    let current_wc = repo.view().get_wc_commit_id(ws_ref);
    let should_remove_view = current_wc == Some(expected_wc_commit_id);
    if should_remove_view {
        let mut forget_tx = repo.start_transaction();
        if forget_tx.repo_mut().remove_workspace(ws_ref).await.is_ok()
            && forget_tx.repo_mut().rebase_descendants().await.is_ok()
        {
            let _ = forget_tx.commit(format!("{reason} {ws_name}")).await;
        }
    }
    // If the shared view now maps `ws_name` to a different commit owned by a concurrent
    // process, leave `WorkspaceService` intact too.
    if current_wc.is_some() && !should_remove_view {
        return;
    }
    delete_remote_workspace_records(
        server_url,
        repo_id,
        ws_name,
        working_copy_type,
        expected_wc_commit_id,
        expected_op_id,
    )
    .await;
}

struct RollbackTempDirGuard(PathBuf);

impl Drop for RollbackTempDirGuard {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

pub async fn cmd_server_clone(
    ui: &mut Ui,
    command_helper: &CommandHelper,
    args: &ServerCloneArgs,
) -> Result<(), CommandError> {
    if command_helper.global_args().at_operation.is_some() {
        return Err(cli_error("--at-op is not respected"));
    }
    if args.repo_id.trim().is_empty() {
        return Err(user_error("Repository ID must not be empty or whitespace"));
    }
    if let Some(proj) = args.project_id.as_deref()
        && proj.trim().is_empty()
    {
        return Err(user_error("--project-id must not be empty or whitespace"));
    }
    if let Some(ws) = args.workspace_name.as_deref()
        && ws.trim().is_empty()
    {
        return Err(user_error(
            "--workspace-name must not be empty or whitespace",
        ));
    }

    let working_copy_factory: Box<dyn jj_lib::working_copy::WorkingCopyFactory> =
        match args.working_copy_type.as_str() {
            "jj_server" => Box::new(JjServerWorkingCopyFactory::new()),
            "local" => Box::new(jj_lib::local_working_copy::LocalWorkingCopyFactory {}),
            other => {
                return Err(user_error(format!(
                    "Unsupported working copy type '{other}' (expected 'jj_server' or 'local')"
                )));
            }
        };

    let dest_str = match args.destination.as_deref() {
        Some(dest) => dest,
        None => {
            let mut comps = Path::new(&args.repo_id).components();
            match (comps.next(), comps.next()) {
                (Some(std::path::Component::Normal(_)), None) => args.repo_id.as_str(),
                _ => {
                    return Err(user_error(format!(
                        "Repository ID '{}' cannot be used as a default destination directory; pass an explicit destination path",
                        args.repo_id
                    )));
                }
            }
        }
    };
    let dest_path = Path::new(dest_str);
    if dest_path.exists() {
        let is_non_empty = fs::read_dir(dest_path)
            .map_err(|e| {
                user_error(format!(
                    "Failed to inspect clone directory {}: {e}",
                    dest_path.display()
                ))
            })?
            .next()
            .is_some();
        if is_non_empty {
            return Err(user_error(
                "Destination path exists and is not an empty directory",
            ));
        }
    }

    let ws_name = args.workspace_name.clone().unwrap_or_else(|| {
        let short = &Uuid::new_v4().simple().to_string()[..8];
        format!("ws-{short}")
    });

    // Validate local settings, signer, and remote workspace availability before creating any
    // local directories or mutating remote state.
    let (init_settings, _) = command_helper.settings_for_new_workspace(ui, dest_path)?;
    let _ = signer_from_settings(&init_settings)
        .map_err(|e| user_error(format!("Failed to initialize signature signer: {e:?}")))?;

    if remote_workspace_exists(&args.server, &args.repo_id, &ws_name, false).await? {
        return Err(user_error(format!(
            "Workspace '{ws_name}' already exists in repository '{}'. Pass a unique `--workspace-name <name>` (or omit `--workspace-name` to generate one) instead of reusing an existing workspace name.",
            args.repo_id
        )));
    }

    let (created_dest, first_created_dir) =
        create_workspace_dest_dir(dest_path, "clone directory")?;
    if !created_dest {
        let mut entries = fs::read_dir(dest_path).map_err(|e| {
            user_error(format!(
                "Failed to inspect clone directory {}: {e}",
                dest_path.display()
            ))
        })?;
        if entries.next().is_some() {
            let jj_dir = dest_path.join(".jj");
            if jj_dir.exists() {
                return Err(user_error(format!(
                    "The destination repo ({}) already exists",
                    jj_dir.display()
                )));
            }
            return Err(user_error(
                "Destination path exists and is not an empty directory",
            ));
        }
    }

    let backend_initializer = move |_settings: &UserSettings, store_path: &Path| {
        let backend = JjServerBackend::init_in_project(
            store_path,
            &args.server,
            None,
            args.project_id.as_deref(),
            Some(&args.repo_id),
            false,
        )
        .map_err(BackendInitError)?;
        Ok(Box::new(backend) as Box<dyn jj_lib::backend::Backend>)
    };

    let op_store_initializer =
        |_settings: &UserSettings, store_path: &Path, _root_op_data: RootOperationData| {
            let op_store = JjServerOpStore::load(store_path).map_err(BackendInitError)?;
            Ok(Box::new(op_store) as Box<dyn jj_lib::op_store::OpStore>)
        };

    let op_heads_store_initializer =
        |_settings: &UserSettings,
         store_path: &Path,
         _root_op_id: &jj_lib::op_store::OperationId| {
            let op_heads_store =
                JjServerOpHeadsStore::load(store_path).map_err(BackendInitError)?;
            Ok(Box::new(op_heads_store) as Box<dyn jj_lib::op_heads_store::OpHeadsStore>)
        };

    let index_store_initializer = |settings: &UserSettings, store_path: &Path| {
        let index_store =
            JjServerIndexStore::init(settings, store_path).map_err(BackendInitError)?;
        Ok(Box::new(index_store) as Box<dyn jj_lib::index_store::IndexStore>)
    };

    let mut created_dot_jj = false;
    let clone_res: Result<(), CommandError> = async {
        // Reload settings once `dest_path` exists on disk so CWD's repository config never leaks
        // into the clone and path-conditional settings resolve against the destination.
        let (clone_settings, _) = command_helper.settings_for_new_workspace(ui, dest_path)?;
        let signer = signer_from_settings(&clone_settings)
            .map_err(|e| user_error(format!("Failed to initialize signature signer: {e:?}")))?;

        let jj_dir = dest_path.join(".jj");
        match fs::create_dir(&jj_dir) {
            Ok(()) => created_dot_jj = true,
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
                return Err(user_error(format!(
                    "The destination repo ({}) already exists",
                    jj_dir.display()
                )));
            }
            Err(e) => {
                return Err(user_error(format!(
                    "Failed to create {}: {e}",
                    jj_dir.display()
                )));
            }
        }
        let repo_dir = jj_dir.join("repo");
        fs::create_dir(&repo_dir)
            .map_err(|e| user_error(format!("Failed to create {}: {e}", repo_dir.display())))?;

        // Initialize `.jj/repo` and load the remote head read-only BEFORE publishing any remote
        // workspace op or `WorkspaceService` entry so invalid `-r` revsets or name collisions
        // fail cleanly without mutating or rolling back shared remote state.
        let init_repo = StoreInitializers {
            backend: &backend_initializer,
            workspace_store: default_workspace_store_initializer(),
            op_store: &op_store_initializer,
            op_heads_store: &op_heads_store_initializer,
            index_store: &index_store_initializer,
            submodule_store: default_submodule_store_initializer(),
        }
        .init_repo(&clone_settings, &repo_dir, signer)
        .await
        .map_err(|e| user_error(format!("Failed to initialize cloned workspace: {e:?}")))?;

        let head_repo = init_repo
            .loader()
            .load_at_head(None)
            .await
            .map_err(|e| user_error(format!("Failed to load remote repository head: {e:?}")))?;

        let workspace_name = WorkspaceNameBuf::from(ws_name.clone());
        if head_repo.view().get_wc_commit_id(&workspace_name).is_some() {
            return Err(user_error(format!(
                "Workspace '{ws_name}' already exists in repository '{}'. Pass a unique `--workspace-name <name>` (or omit `--workspace-name` to generate one) instead of reusing an existing workspace name.",
                args.repo_id
            )));
        }

        let canonical_repo_dir = fs::canonicalize(&repo_dir).map_err(|e| {
            user_error(format!(
                "Failed to canonicalize {}: {e}",
                repo_dir.display()
            ))
        })?;
        let canonical_dest_path = fs::canonicalize(dest_path).map_err(|e| {
            user_error(format!(
                "Failed to canonicalize {}: {e}",
                dest_path.display()
            ))
        })?;

        let target_commit = if let Some(rev_str) = &args.revision {
            let probe_wc_dir = jj_dir.join("probe_working_copy");
            fs::create_dir(&probe_wc_dir).map_err(|e| {
                user_error(format!(
                    "Failed to create temporary revset state directory {}: {e}",
                    probe_wc_dir.display()
                ))
            })?;
            let _probe_guard = RollbackTempDirGuard(probe_wc_dir.clone());
            let probe_wc = LocalWorkingCopyFactory {}
                .init_working_copy(
                    head_repo.store().clone(),
                    canonical_dest_path.clone(),
                    probe_wc_dir,
                    head_repo.op_id().clone(),
                    workspace_name.clone(),
                    &clone_settings,
                )
                .map_err(|e| {
                    user_error(format!(
                        "Failed to prepare revset evaluation context: {e:?}"
                    ))
                })?;
            let probe_ws = Workspace::new(
                &canonical_dest_path,
                canonical_repo_dir.clone(),
                probe_wc,
                head_repo.loader().clone(),
            )
            .map_err(|e| user_error(format!("Failed to open revset workspace: {e:?}")))?;
            let workspace_command =
                command_helper.for_workable_repo(ui, probe_ws, head_repo.clone())?;
            let rev_arg = RevisionArg::from(rev_str.clone());
            Some(workspace_command.resolve_single_rev(ui, &rev_arg).await?)
        } else {
            select_default_clone_head(&head_repo, None).await?
        };

        // Publish the new workspace on top of `head_repo` in one transaction only after `-r` (or
        // the default head) has resolved.
        let checkout_parent = match &target_commit {
            Some(commit) => commit.clone(),
            None => head_repo.store().root_commit().await,
        };
        let mut tx = head_repo.start_transaction();
        let wc_commit = tx
            .repo_mut()
            .check_out(workspace_name.clone(), &checkout_parent)
            .await
            .map_err(|e| user_error(format!("Failed to check out cloned commit: {e:?}")))?;
        let own_wc_commit_id = wc_commit.id().clone();
        let op_desc = if let Some(target) = &target_commit {
            format!(
                "add workspace '{}' and check out {}",
                workspace_name.as_symbol(),
                target.id().hex()
            )
        } else {
            format!("add workspace '{}'", workspace_name.as_symbol())
        };
        let published_repo = match tx.commit(op_desc).await {
            Ok(repo) => repo,
            Err(e) => {
                if let Ok(latest_repo) = head_repo.loader().load_at_head(None).await {
                    rollback_created_remote_workspace(
                        &latest_repo,
                        &args.server,
                        &args.repo_id,
                        &ws_name,
                        &args.working_copy_type,
                        "forget failed clone workspace",
                        &own_wc_commit_id,
                        None,
                    )
                    .await;
                }
                return Err(user_error(format!(
                    "Failed to publish cloned workspace: {e:?}"
                )));
            }
        };
        let own_op_id = published_repo.op_id().clone();

        let post_publish_res: Result<(), CommandError> = async {
            let working_copy_state_path = jj_dir.join("working_copy");
            fs::create_dir(&working_copy_state_path).map_err(|e| {
                user_error(format!(
                    "Failed to create {}: {e}",
                    working_copy_state_path.display()
                ))
            })?;
            let working_copy = if target_commit.is_some() {
                // Initialize local working-copy metadata without a transient empty-tree
                // `UpdateWorkspace` RPC; `workspace.check_out` materializes the files and syncs
                // the final checkout state in a single RPC.
                let _ = LocalWorkingCopyFactory {}
                    .init_working_copy(
                        published_repo.store().clone(),
                        canonical_dest_path.clone(),
                        working_copy_state_path.clone(),
                        own_op_id.clone(),
                        workspace_name.clone(),
                        published_repo.settings(),
                    )
                    .map_err(|e| {
                        user_error(format!("Failed to initialize local working copy: {e:?}"))
                    })?;
                working_copy_factory
                    .load_working_copy(
                        published_repo.store().clone(),
                        canonical_dest_path.clone(),
                        working_copy_state_path.clone(),
                        published_repo.settings(),
                    )
                    .map_err(|e| user_error(format!("Failed to load working copy: {e:?}")))?
            } else {
                working_copy_factory
                    .init_working_copy(
                        published_repo.store().clone(),
                        canonical_dest_path.clone(),
                        working_copy_state_path.clone(),
                        own_op_id.clone(),
                        workspace_name.clone(),
                        published_repo.settings(),
                    )
                    .map_err(|e| user_error(format!("Failed to initialize working copy: {e:?}")))?
            };
            fs::write(working_copy_state_path.join("type"), working_copy.name()).map_err(|e| {
                user_error(format!("Failed to write working copy type metadata: {e}"))
            })?;
            let mut workspace = Workspace::new(
                &canonical_dest_path,
                canonical_repo_dir,
                working_copy,
                published_repo.loader().clone(),
            )
            .map_err(|e| user_error(format!("Failed to open cloned workspace: {e:?}")))?;
            published_repo
                .loader()
                .workspace_store()
                .add(workspace.workspace_name(), workspace.workspace_root())
                .map_err(|e| {
                    user_error(format!("Failed to register cloned workspace locally: {e:?}"))
                })?;
            if target_commit.is_some() {
                workspace
                    .check_out(own_op_id.clone(), None, &wc_commit)
                    .await
                    .map_err(|e| {
                        user_error(format!("Failed to materialize cloned working copy: {e:?}"))
                    })?;
            }
            Ok(())
        }
        .await;

        if let Err(err) = post_publish_res {
            let latest_rollback_repo = published_repo
                .loader()
                .load_at_head(None)
                .await
                .unwrap_or(published_repo);
            rollback_created_remote_workspace(
                &latest_rollback_repo,
                &args.server,
                &args.repo_id,
                &ws_name,
                &args.working_copy_type,
                "forget failed clone workspace",
                &own_wc_commit_id,
                Some(&own_op_id),
            )
            .await;
            return Err(err);
        }
        Ok(())
    }
    .await;

    if let Err(err) = clone_res {
        cleanup_failed_workspace_dirs(
            dest_path,
            created_dest,
            created_dot_jj,
            first_created_dir.as_deref(),
            true,
        );
        return Err(err);
    }

    println!(
        "Cloned JJ Server repository {} into {}",
        args.repo_id,
        dest_path.display()
    );
    Ok(())
}

async fn select_default_clone_head(
    repo: &ReadonlyRepo,
    own_wc_id: Option<&jj_lib::backend::CommitId>,
) -> Result<Option<Commit>, CommandError> {
    let root_id = repo.store().root_commit_id();
    let wc_commit_ids: HashSet<&jj_lib::backend::CommitId> =
        repo.view().wc_commit_ids().values().collect();
    let mut candidates = Vec::new();
    for head_id in repo.view().heads() {
        if head_id == root_id || Some(head_id) == own_wc_id {
            continue;
        }
        let commit = repo
            .store()
            .get_commit_async(head_id)
            .await
            .map_err(|e| user_error(format!("Failed to read remote head commit: {e:?}")))?;
        if !commit.description().is_empty() {
            candidates.push((true, commit.committer().timestamp.timestamp.0, commit));
            continue;
        }
        let is_non_empty = !commit
            .is_empty(repo.index())
            .await
            .map_err(|e| user_error(format!("Failed to inspect head tree: {e:?}")))?;
        // Only unwrap or skip an empty, undescribed head when it is a peer workspace's active `@`:
        // skip peer `@` commits directly atop `root()` (freshly initialized repos) and unwrap peer
        // `@` commits atop a single non-root parent so clones never stack directly on another
        // workspace's empty `@`. Leave intentional non-WC empty commits unwrapped.
        if !is_non_empty && wc_commit_ids.contains(head_id) {
            if commit.parent_ids().len() == 1 {
                let parent_id = &commit.parent_ids()[0];
                if parent_id == root_id {
                    continue;
                }
                let parent = repo
                    .store()
                    .get_commit_async(parent_id)
                    .await
                    .map_err(|e| user_error(format!("Failed to read parent commit: {e:?}")))?;
                let parent_is_interesting = !parent.description().is_empty()
                    || !parent
                        .is_empty(repo.index())
                        .await
                        .map_err(|e| user_error(format!("Failed to inspect parent tree: {e:?}")))?;
                if parent_is_interesting {
                    candidates.push((true, parent.committer().timestamp.timestamp.0, parent));
                } else if !wc_commit_ids.contains(parent_id) {
                    candidates.push((false, parent.committer().timestamp.timestamp.0, parent));
                }
            } else {
                candidates.push((false, commit.committer().timestamp.timestamp.0, commit));
            }
        } else {
            candidates.push((
                is_non_empty,
                commit.committer().timestamp.timestamp.0,
                commit,
            ));
        }
    }

    candidates.sort_by(|a, b| {
        a.0.cmp(&b.0)
            .then_with(|| a.1.cmp(&b.1))
            .then_with(|| a.2.id().cmp(b.2.id()))
    });
    Ok(candidates.pop().map(|(_, _, c)| c))
}

#[cfg(test)]
mod tests {
    use super::*;
    use jj_lib::config::StackedConfig;

    #[tokio::test]
    async fn rollback_created_remote_workspace_cleans_owned_workspace_and_preserves_peers() {
        let server = testutils::spawn_server().await;
        let dir = tempfile::tempdir().unwrap();
        let store_dir = dir.path().join("store");
        fs::create_dir_all(&store_dir).unwrap();

        let backend = JjServerBackend::init_in_project(
            &store_dir,
            server.url(),
            None,
            Some("proj-rb"),
            Some("repo-rb"),
            true,
        )
        .unwrap();
        let repo_id = backend.repo_id().to_string();

        let settings =
            UserSettings::from_config_and_home_dir(StackedConfig::with_defaults(), None).unwrap();
        let index_dir = dir.path().join("idx");
        let submod_dir = dir.path().join("submod");
        let ws_store_dir = dir.path().join("ws_store");
        fs::create_dir_all(&index_dir).unwrap();
        fs::create_dir_all(&submod_dir).unwrap();
        fs::create_dir_all(&ws_store_dir).unwrap();
        let store = jj_lib::store::Store::new(
            Box::new(backend),
            signer_from_settings(&settings).unwrap(),
            settings.merge_options().unwrap(),
        );
        let ws_store = default_workspace_store_initializer()(&settings, &ws_store_dir).unwrap();
        let op_store = Arc::new(JjServerOpStore::new(
            repo_id.clone(),
            server.url().to_string(),
        ));
        let op_heads_store = Arc::new(JjServerOpHeadsStore::new(
            repo_id.clone(),
            server.url().to_string(),
        ));
        let loader = jj_lib::repo::RepoLoader::new(
            settings,
            store,
            Arc::from(ws_store),
            op_store,
            op_heads_store.clone(),
            Arc::new(jj_lib::default_index::DefaultIndexStore::init(&index_dir).unwrap()),
            Arc::new(jj_lib::default_submodule_store::DefaultSubmoduleStore::init(&submod_dir)),
        );

        // Publish an existing "default" workspace and a leaked "failed-ws" workspace op +
        // WorkspaceService record (simulating a post-publish failure during init or clone).
        let repo = loader.load_at_head(None).await.unwrap();
        let mut tx = repo.start_transaction();
        tx.repo_mut()
            .check_out(
                WorkspaceNameBuf::from("default"),
                &repo.store().root_commit().await,
            )
            .await
            .unwrap();
        let repo = tx.commit("add default workspace").await.unwrap();

        let mut tx2 = repo.start_transaction();
        let failed_wc = tx2
            .repo_mut()
            .check_out(
                WorkspaceNameBuf::from("failed-ws"),
                &repo.store().root_commit().await,
            )
            .await
            .unwrap();
        let repo2 = tx2.commit("add failed-ws workspace").await.unwrap();
        let failed_op_id = repo2.op_id().clone();

        let server_url_owned = server.url().to_string();
        let repo_id_owned = repo_id.clone();
        let op_bytes = failed_op_id.as_bytes().to_vec();
        #[allow(deprecated)]
        jj_server_lib::util::run_on_tokio(async move {
            let mut client =
                jj_server_lib::util::connect_workspace_client(server_url_owned).await?;
            client
                .update_workspace(jj_server_common::workspace::UpdateWorkspaceRequest {
                    workspace: Some(jj_server_common::workspace::WorkspaceState {
                        repo_id: repo_id_owned,
                        user: "alice@example.com".to_string(),
                        workspace_name: "failed-ws".to_string(),
                        commit_id: Vec::new(),
                        operation_id: op_bytes,
                        tree_id: jj_server_common::EMPTY_TREE_ID_BYTES.to_vec(),
                        sparse_patterns: vec![String::new()],
                        tree_ids: vec![jj_server_common::EMPTY_TREE_ID_BYTES.to_vec()],
                        conflict_labels: Vec::new(),
                        sparse_patterns_set: true,
                    }),
                    expected_operation_id: None,
                })
                .await?;
            Ok(())
        })
        .await
        .unwrap();

        assert!(
            remote_workspace_exists(server.url(), &repo_id, "failed-ws", false)
                .await
                .unwrap()
        );

        rollback_created_remote_workspace(
            &repo2,
            server.url(),
            &repo_id,
            "failed-ws",
            JjServerWorkingCopy::name(),
            "forget failed init workspace",
            failed_wc.id(),
            Some(&failed_op_id),
        )
        .await;

        assert!(
            !remote_workspace_exists(server.url(), &repo_id, "failed-ws", false)
                .await
                .unwrap(),
            "failed-ws must be forgotten from remote view"
        );
        assert!(
            remote_workspace_exists(server.url(), &repo_id, "default", false)
                .await
                .unwrap(),
            "existing peer workspace 'default' must remain intact"
        );

        let server_url_check = server.url().to_string();
        let repo_id_check = repo_id.clone();
        let leaked_ws = jj_server_lib::util::run_on_tokio(async move {
            let mut client =
                jj_server_lib::util::connect_workspace_client(server_url_check).await?;
            Ok(client
                .get_workspace(jj_server_common::workspace::GetWorkspaceRequest {
                    repo_id: repo_id_check,
                    workspace_name: "failed-ws".to_string(),
                })
                .await?
                .into_inner()
                .workspace)
        })
        .await
        .unwrap();
        assert!(
            leaked_ws.is_none(),
            "WorkspaceService record for failed-ws must be deleted"
        );

        // Calling rollback for a workspace that was never published must not create a new op.
        let latest_repo = loader.load_at_head(None).await.unwrap();
        let heads_before = op_heads_store
            .get_op_heads_without_reconciliation()
            .await
            .unwrap();
        rollback_created_remote_workspace(
            &latest_repo,
            server.url(),
            &repo_id,
            "never-published-ws",
            JjServerWorkingCopy::name(),
            "forget failed init workspace",
            failed_wc.id(),
            None,
        )
        .await;
        let heads_after = op_heads_store
            .get_op_heads_without_reconciliation()
            .await
            .unwrap();
        assert_eq!(
            heads_before, heads_after,
            "rollback for unpublished workspace must not emit a spurious op"
        );
    }

    #[test]
    fn cleanup_failed_workspace_dirs_preserves_concurrent_sibling_and_preexisting_dest() {
        let root = tempfile::tempdir().unwrap();

        // Nested missing ancestors with a concurrent sibling created under `first_created_dir`:
        // removes `dest` and empty intermediate dirs, but preserves `work/ws2`.
        let dest = root.path().join("work/nested/ws1");
        let (created_dest, first_created) =
            create_workspace_dest_dir(&dest, "destination directory").unwrap();
        assert!(created_dest);
        assert_eq!(
            first_created.as_deref(),
            Some(root.path().join("work").as_path())
        );
        fs::create_dir_all(dest.join(".jj/repo")).unwrap();
        let sibling_file = root.path().join("work/ws2/keep.txt");
        fs::create_dir_all(sibling_file.parent().unwrap()).unwrap();
        fs::write(&sibling_file, "concurrent sibling").unwrap();

        cleanup_failed_workspace_dirs(&dest, true, true, first_created.as_deref(), true);
        assert!(!dest.exists(), "failed destination dir must be removed");
        assert!(
            !root.path().join("work/nested").exists(),
            "empty created intermediate dir should be removed"
        );
        assert_eq!(
            fs::read_to_string(&sibling_file).unwrap(),
            "concurrent sibling",
            "concurrent sibling under first_created_dir must never be deleted"
        );

        // When no sibling exists, all newly created empty ancestors up to `first_created_dir`
        // are removed (including non-recursive `init` mode).
        let dest_empty = root.path().join("empty_chain/a/b/ws");
        let (created_empty, first_empty) =
            create_workspace_dest_dir(&dest_empty, "destination directory").unwrap();
        assert!(created_empty);
        fs::create_dir_all(dest_empty.join(".jj")).unwrap();
        cleanup_failed_workspace_dirs(&dest_empty, true, true, first_empty.as_deref(), false);
        assert!(
            !root.path().join("empty_chain").exists(),
            "all empty newly created ancestor dirs should be cleaned up"
        );

        // When `dest` was created by us (`created_dest = true`) but a concurrent racer won
        // `mkdir .jj` (`created_dot_jj = false`), cleanup must NEVER delete the racer's `.jj`.
        let raced_dest = root.path().join("raced_chain/ws");
        let (created_raced, first_raced) =
            create_workspace_dest_dir(&raced_dest, "destination directory").unwrap();
        assert!(created_raced);
        let winner_marker = raced_dest.join(".jj/winner");
        fs::create_dir_all(winner_marker.parent().unwrap()).unwrap();
        fs::write(&winner_marker, "winner").unwrap();
        cleanup_failed_workspace_dirs(&raced_dest, true, false, first_raced.as_deref(), true);
        assert_eq!(
            fs::read_to_string(&winner_marker).unwrap(),
            "winner",
            "created_dest && !created_dot_jj must never delete a racing winner's .jj"
        );

        // When `dest` already existed (`created_dest = false`), only newly created `.jj` is removed.
        let existing_dest = root.path().join("existing_dest");
        fs::create_dir_all(&existing_dest).unwrap();
        let (created_existing, _) =
            create_workspace_dest_dir(&existing_dest, "destination directory").unwrap();
        assert!(!created_existing);
        let existing_file = existing_dest.join("user_file.txt");
        fs::write(&existing_file, "keep me").unwrap();
        fs::create_dir_all(existing_dest.join(".jj/repo")).unwrap();
        cleanup_failed_workspace_dirs(&existing_dest, false, true, None, false);
        assert!(!existing_dest.join(".jj").exists());
        assert_eq!(fs::read_to_string(&existing_file).unwrap(), "keep me");

        // When neither `dest` nor `.jj` was created by us, existing `.jj` is left untouched.
        fs::create_dir_all(existing_dest.join(".jj/repo")).unwrap();
        cleanup_failed_workspace_dirs(&existing_dest, false, false, None, true);
        assert!(existing_dest.join(".jj/repo").exists());

        // `create_workspace_dest_dir` edge cases: existing regular file, trailing slash, `.`,
        // broken symlink, and symlink to an existing directory.
        let reg_file = root.path().join("not_a_dir");
        fs::write(&reg_file, "file").unwrap();
        assert!(
            create_workspace_dest_dir(&reg_file, "destination directory").is_err(),
            "existing regular file must be rejected"
        );
        assert_eq!(fs::read_to_string(&reg_file).unwrap(), "file");

        let trail_path = PathBuf::from(format!("{}/", root.path().join("trail_a/ws").display()));
        let (created_trail, first_trail) =
            create_workspace_dest_dir(&trail_path, "destination directory").unwrap();
        assert!(created_trail);
        assert_eq!(
            first_trail.as_deref(),
            Some(root.path().join("trail_a").as_path())
        );
        cleanup_failed_workspace_dirs(&trail_path, true, false, first_trail.as_deref(), false);
        assert!(!root.path().join("trail_a").exists());

        let (created_dot, first_dot) =
            create_workspace_dest_dir(Path::new("."), "destination directory").unwrap();
        assert!(!created_dot);
        assert!(first_dot.is_none());

        #[cfg(unix)]
        {
            use std::os::unix::fs::symlink;

            let broken_link = root.path().join("broken_link");
            symlink(root.path().join("missing_target"), &broken_link).unwrap();
            assert!(
                create_workspace_dest_dir(&broken_link, "destination directory").is_err(),
                "broken symlink must be rejected"
            );
            assert!(fs::symlink_metadata(&broken_link).is_ok());

            let real_dir = root.path().join("real_dir");
            fs::create_dir(&real_dir).unwrap();
            let dir_link = root.path().join("dir_link");
            symlink(&real_dir, &dir_link).unwrap();
            let (created_link, first_link) =
                create_workspace_dest_dir(&dir_link, "destination directory").unwrap();
            assert!(!created_link);
            assert!(first_link.is_none());
        }
    }

    #[tokio::test]
    async fn select_default_clone_head_skips_peer_empty_wc_on_root_and_preserves_non_wc_empty_head()
    {
        let server = testutils::spawn_server().await;
        let dir = tempfile::tempdir().unwrap();
        let store_dir = dir.path().join("store");
        fs::create_dir_all(&store_dir).unwrap();

        let backend = JjServerBackend::init_in_project(
            &store_dir,
            server.url(),
            None,
            Some("proj-head-sel"),
            Some("repo-head-sel"),
            true,
        )
        .unwrap();
        let repo_id = backend.repo_id().to_string();

        let settings =
            UserSettings::from_config_and_home_dir(StackedConfig::with_defaults(), None).unwrap();
        let index_dir = dir.path().join("idx");
        let submod_dir = dir.path().join("submod");
        let ws_store_dir = dir.path().join("ws_store");
        fs::create_dir_all(&index_dir).unwrap();
        fs::create_dir_all(&submod_dir).unwrap();
        fs::create_dir_all(&ws_store_dir).unwrap();
        let store = jj_lib::store::Store::new(
            Box::new(backend),
            signer_from_settings(&settings).unwrap(),
            settings.merge_options().unwrap(),
        );
        let ws_store = default_workspace_store_initializer()(&settings, &ws_store_dir).unwrap();
        let op_store = Arc::new(JjServerOpStore::new(
            repo_id.clone(),
            server.url().to_string(),
        ));
        let op_heads_store = Arc::new(JjServerOpHeadsStore::new(repo_id, server.url().to_string()));
        let loader = jj_lib::repo::RepoLoader::new(
            settings,
            store,
            Arc::from(ws_store),
            op_store,
            op_heads_store,
            Arc::new(jj_lib::default_index::DefaultIndexStore::init(&index_dir).unwrap()),
            Arc::new(jj_lib::default_submodule_store::DefaultSubmoduleStore::init(&submod_dir)),
        );

        // Freshly initialized repo with only a peer workspace's empty WC commit on `root()`:
        // must return `None` so the clone stays on `root()` instead of stacking on `@`.
        let repo = loader.load_at_head(None).await.unwrap();
        let root_commit = repo.store().root_commit().await;
        let mut tx = repo.start_transaction();
        let _peer_wc = tx
            .repo_mut()
            .check_out(WorkspaceNameBuf::from("default"), &root_commit)
            .await
            .unwrap();
        let own_wc = tx
            .repo_mut()
            .check_out(WorkspaceNameBuf::from("ws-clone"), &root_commit)
            .await
            .unwrap();
        let repo = tx.commit("add peer and clone workspaces").await.unwrap();

        let selected_fresh = select_default_clone_head(&repo, Some(own_wc.id()))
            .await
            .unwrap();
        assert!(
            selected_fresh.is_none(),
            "freshly initialized repo with only empty peer WC on root() must return None, got: {:?}",
            selected_fresh.map(|c| c.id().hex())
        );

        // An intentional empty, undescribed non-WC head atop a described parent must NOT be
        // unwrapped to its parent.
        let mut tx2 = repo.start_transaction();
        let c1 = tx2
            .repo_mut()
            .new_commit(vec![root_commit.id().clone()], root_commit.tree())
            .set_description("release v1")
            .write()
            .await
            .unwrap();
        let non_wc_empty = tx2
            .repo_mut()
            .new_commit(vec![c1.id().clone()], c1.tree())
            .write()
            .await
            .unwrap();
        let repo = tx2.commit("add non-WC empty head").await.unwrap();

        let selected_non_wc = select_default_clone_head(&repo, Some(own_wc.id()))
            .await
            .unwrap()
            .expect("non-WC empty head should be selected");
        assert_eq!(
            selected_non_wc.id(),
            non_wc_empty.id(),
            "non-WC empty head must stay unwrapped instead of falling back to its parent"
        );

        // A peer workspace's empty, undescribed WC commit atop `c1` unwraps to `c1`.
        let mut tx3 = repo.start_transaction();
        let _peer_wc_on_c1 = tx3
            .repo_mut()
            .check_out(WorkspaceNameBuf::from("default"), &c1)
            .await
            .unwrap();
        tx3.repo_mut().rebase_descendants().await.unwrap();
        let repo = tx3.commit("peer workspace on c1").await.unwrap();

        let selected_unwrapped = select_default_clone_head(&repo, Some(own_wc.id()))
            .await
            .unwrap()
            .expect("peer empty WC atop described commit should unwrap to c1");
        assert_eq!(selected_unwrapped.id(), c1.id());
    }

    #[tokio::test]
    async fn rollback_created_remote_workspace_preserves_workspace_owned_by_another_commit() {
        let server = testutils::spawn_server().await;
        let dir = tempfile::tempdir().unwrap();
        let store_dir = dir.path().join("store");
        fs::create_dir_all(&store_dir).unwrap();

        let backend = JjServerBackend::init_in_project(
            &store_dir,
            server.url(),
            None,
            Some("proj-own"),
            Some("repo-own"),
            true,
        )
        .unwrap();
        let repo_id = backend.repo_id().to_string();

        let settings =
            UserSettings::from_config_and_home_dir(StackedConfig::with_defaults(), None).unwrap();
        let index_dir = dir.path().join("idx");
        let submod_dir = dir.path().join("submod");
        let ws_store_dir = dir.path().join("ws_store");
        fs::create_dir_all(&index_dir).unwrap();
        fs::create_dir_all(&submod_dir).unwrap();
        fs::create_dir_all(&ws_store_dir).unwrap();
        let store = jj_lib::store::Store::new(
            Box::new(backend),
            signer_from_settings(&settings).unwrap(),
            settings.merge_options().unwrap(),
        );
        let ws_store = default_workspace_store_initializer()(&settings, &ws_store_dir).unwrap();
        let op_store = Arc::new(JjServerOpStore::new(
            repo_id.clone(),
            server.url().to_string(),
        ));
        let op_heads_store = Arc::new(JjServerOpHeadsStore::new(
            repo_id.clone(),
            server.url().to_string(),
        ));
        let loader = jj_lib::repo::RepoLoader::new(
            settings,
            store,
            Arc::from(ws_store),
            op_store,
            op_heads_store,
            Arc::new(jj_lib::default_index::DefaultIndexStore::init(&index_dir).unwrap()),
            Arc::new(jj_lib::default_submodule_store::DefaultSubmoduleStore::init(&submod_dir)),
        );

        // Publish workspace "ci" owned by clone A (`ci_wc_a`, `repo_a.op_id()`).
        let repo = loader.load_at_head(None).await.unwrap();
        let mut tx = repo.start_transaction();
        let ci_wc_a = tx
            .repo_mut()
            .check_out(
                WorkspaceNameBuf::from("ci"),
                &repo.store().root_commit().await,
            )
            .await
            .unwrap();
        let repo_a = tx.commit("add workspace 'ci'").await.unwrap();
        let op_a = repo_a.op_id().clone();

        let server_url_up = server.url().to_string();
        let repo_id_up = repo_id.clone();
        let op_a_bytes = op_a.as_bytes().to_vec();
        #[allow(deprecated)]
        jj_server_lib::util::run_on_tokio(async move {
            let mut client = jj_server_lib::util::connect_workspace_client(server_url_up).await?;
            client
                .update_workspace(jj_server_common::workspace::UpdateWorkspaceRequest {
                    workspace: Some(jj_server_common::workspace::WorkspaceState {
                        repo_id: repo_id_up,
                        user: "ci@example.com".to_string(),
                        workspace_name: "ci".to_string(),
                        commit_id: Vec::new(),
                        operation_id: op_a_bytes,
                        tree_id: jj_server_common::EMPTY_TREE_ID_BYTES.to_vec(),
                        sparse_patterns: vec![String::new()],
                        tree_ids: vec![jj_server_common::EMPTY_TREE_ID_BYTES.to_vec()],
                        conflict_labels: Vec::new(),
                        sparse_patterns_set: true,
                    }),
                    expected_operation_id: None,
                })
                .await?;
            Ok(())
        })
        .await
        .unwrap();

        // A failing concurrent clone/init B rolling back with a different expected commit ID
        // (with or without an expected op ID) must preserve A's "ci" in both the shared view and
        // WorkspaceService.
        let other_commit_id = CommitId::from_bytes(&[0xab; jj_server_common::COMMIT_ID_LENGTH]);
        let other_op_id = OperationId::from_bytes(&[0xcd; jj_server_common::OPERATION_ID_LENGTH]);
        for expected_op in [None, Some(&other_op_id)] {
            rollback_created_remote_workspace(
                &repo_a,
                server.url(),
                &repo_id,
                "ci",
                JjServerWorkingCopy::name(),
                "forget failed clone workspace",
                &other_commit_id,
                expected_op,
            )
            .await;

            assert!(
                remote_workspace_exists(server.url(), &repo_id, "ci", false)
                    .await
                    .unwrap(),
                "mismatched rollback must NOT remove another workspace from shared view"
            );
            let server_url_chk = server.url().to_string();
            let repo_id_chk = repo_id.clone();
            let surviving = jj_server_lib::util::run_on_tokio(async move {
                let mut client =
                    jj_server_lib::util::connect_workspace_client(server_url_chk).await?;
                Ok(client
                    .get_workspace(jj_server_common::workspace::GetWorkspaceRequest {
                        repo_id: repo_id_chk,
                        workspace_name: "ci".to_string(),
                    })
                    .await?
                    .into_inner()
                    .workspace)
            })
            .await
            .unwrap();
            assert!(
                surviving.is_some(),
                "mismatched rollback must NOT delete another workspace's WorkspaceService record"
            );
        }

        // Rolling back with clone A's own commit/op ID cleans up both view and WorkspaceService.
        rollback_created_remote_workspace(
            &repo_a,
            server.url(),
            &repo_id,
            "ci",
            JjServerWorkingCopy::name(),
            "forget failed clone workspace",
            ci_wc_a.id(),
            Some(&op_a),
        )
        .await;
        assert!(
            !remote_workspace_exists(server.url(), &repo_id, "ci", false)
                .await
                .unwrap(),
            "matching rollback must remove this clone's workspace from shared view"
        );
        let server_url_chk2 = server.url().to_string();
        let repo_id_chk2 = repo_id.clone();
        let deleted = jj_server_lib::util::run_on_tokio(async move {
            let mut client = jj_server_lib::util::connect_workspace_client(server_url_chk2).await?;
            Ok(client
                .get_workspace(jj_server_common::workspace::GetWorkspaceRequest {
                    repo_id: repo_id_chk2,
                    workspace_name: "ci".to_string(),
                })
                .await?
                .into_inner()
                .workspace)
        })
        .await
        .unwrap();
        assert!(
            deleted.is_none(),
            "matching rollback must delete this clone's WorkspaceService record"
        );
    }
}
