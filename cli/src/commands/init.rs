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

//! `jj server init` command for creating or attaching a local JJ Server workspace.
//!
//! # Authority and Crash-Safety Ordering
//! Validates CLI arguments, settings, signing configuration, and workspace-name uniqueness
//! before publishing any remote workspace operation or `WorkspaceService` record.
//! Initializes `.jj/repo` and verifies the workspace name against the remote head read-only
//! first, then publishes the workspace in one transaction before initializing the working
//! copy and running `--index-commit` indexing. If publishing or post-publish steps fail,
//! rollback only forgets or deletes the remote workspace when it still matches this
//! invocation's commit or operation ID, never clobbering a concurrent winner's workspace.

use std::fs;
use std::path::Path;
use std::sync::{Arc, Mutex};

use clap::Parser;
use jj_cli::cli_util::CommandHelper;
use jj_cli::command_error::{CommandError, user_error};
use jj_cli::ui::Ui;
use jj_lib::backend::{BackendInitError, CommitId};
use jj_lib::default_backend_factories::{
    default_submodule_store_initializer, default_workspace_store_initializer,
};
use jj_lib::object_id::ObjectId as _;
use jj_lib::op_store::RootOperationData;
use jj_lib::ref_name::WorkspaceNameBuf;
use jj_lib::repo::Repo as _;
use jj_lib::settings::UserSettings;
use jj_lib::signing_factory::signer_from_settings;
use jj_lib::store_factories::StoreInitializers;
use jj_lib::workspace::Workspace;
use jj_server_lib::backend::JjServerBackend;
use jj_server_lib::index_store::JjServerIndexStore;
use jj_server_lib::op_heads_store::JjServerOpHeadsStore;
use jj_server_lib::op_store::JjServerOpStore;
use jj_server_lib::working_copy::JjServerWorkingCopyFactory;

use crate::commands::clone::{
    cleanup_failed_workspace_dirs, create_workspace_dest_dir, remote_workspace_exists,
    rollback_created_remote_workspace,
};

#[derive(Parser, Clone, Debug)]
pub struct ServerInitArgs {
    /// Remote gRPC server URL (e.g. http://127.0.0.1:8080)
    #[arg(long)]
    pub server: String,

    /// Create and register a new remote repository (default when --repo-id is omitted)
    #[arg(long)]
    pub create: bool,

    /// Existing remote repository ID to attach to (or explicit ID when paired with --create)
    #[arg(long)]
    pub repo_id: Option<String>,

    /// Optional shared project ID owning commits, trees, symlinks, and blobs across repositories
    /// (pass when attaching with `--repo-id` to share local `jj-server-daemon` L1/L2 cache entries)
    #[arg(long)]
    pub project_id: Option<String>,

    /// Optional human-readable repository name when creating a new repository
    #[arg(long)]
    pub name: Option<String>,

    /// Local workspace identifier recorded in repository views
    #[arg(long, default_value = "default")]
    pub workspace_name: String,

    /// Working copy implementation ("jj_server" syncs state to WorkspaceService, or "local")
    #[arg(long, default_value = "jj_server")]
    pub working_copy_type: String,

    /// Full commit ID to index with its ancestors so it resolves when
    /// jj-server.sync-project-commits is false (repeatable)
    #[arg(long = "index-commit", value_name = "COMMIT_ID")]
    pub index_commits: Vec<String>,

    /// Destination directory for the local workspace
    #[arg(default_value = ".")]
    pub destination: String,
}

pub async fn cmd_server_init(
    ui: &mut Ui,
    command_helper: &CommandHelper,
    args: &ServerInitArgs,
) -> Result<(), CommandError> {
    let index_commit_ids = args
        .index_commits
        .iter()
        .map(|hex| {
            CommitId::try_from_hex(hex)
                .filter(|id| id.as_bytes().len() == jj_server_common::COMMIT_ID_LENGTH)
                .ok_or_else(|| {
                    user_error(format!("--index-commit expects a full commit ID: {hex}"))
                })
        })
        .collect::<Result<Vec<_>, _>>()?;

    if args.workspace_name.trim().is_empty() {
        return Err(user_error(
            "--workspace-name must not be empty or whitespace",
        ));
    }
    if let Some(repo_id) = args.repo_id.as_deref()
        && repo_id.trim().is_empty()
    {
        return Err(user_error("--repo-id must not be empty or whitespace"));
    }
    if let Some(project_id) = args.project_id.as_deref()
        && project_id.trim().is_empty()
    {
        return Err(user_error("--project-id must not be empty or whitespace"));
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

    let dest_path = Path::new(&args.destination);
    let (user_settings, _) = command_helper.settings_for_new_workspace(ui, dest_path)?;
    let _ = signer_from_settings(&user_settings)
        .map_err(|e| user_error(format!("Failed to initialize signature signer: {e:?}")))?;

    let should_create = args.create || args.repo_id.is_none();
    if let Some(existing_repo_id) = args.repo_id.as_deref()
        && remote_workspace_exists(
            &args.server,
            existing_repo_id,
            &args.workspace_name,
            should_create,
        )
        .await?
    {
        return Err(user_error(format!(
            "Workspace '{}' already exists in repository '{existing_repo_id}'. Pass a unique `--workspace-name <name>` (or use `jj server clone`) instead of reusing an existing workspace name.",
            args.workspace_name
        )));
    }

    let (created_dest, first_created_dir) =
        create_workspace_dest_dir(dest_path, "destination directory")?;

    let allocated_ids = Arc::new(Mutex::new((String::new(), String::new())));
    let ids_slot = Arc::clone(&allocated_ids);

    let backend_initializer = move |_settings: &UserSettings, store_path: &Path| {
        let backend = JjServerBackend::init_in_project(
            store_path,
            &args.server,
            args.name.as_deref(),
            args.project_id.as_deref(),
            args.repo_id.as_deref(),
            should_create,
        )
        .map_err(BackendInitError)?;
        *ids_slot.lock().unwrap() = (
            backend.repo_id().to_string(),
            backend.project_id().to_string(),
        );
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
    let init_res: Result<(), CommandError> = async {
        // Reload settings once `dest_path` exists on disk so CWD's repository config never leaks
        // into the initialized workspace and path-conditional settings resolve against `dest_path`.
        let (init_settings, _) = command_helper.settings_for_new_workspace(ui, dest_path)?;
        let signer = signer_from_settings(&init_settings)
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
        // workspace op or `WorkspaceService` record so failures before publish never roll back a
        // racing winner's workspace.
        let init_repo = StoreInitializers {
            backend: &backend_initializer,
            workspace_store: default_workspace_store_initializer(),
            op_store: &op_store_initializer,
            op_heads_store: &op_heads_store_initializer,
            index_store: &index_store_initializer,
            submodule_store: default_submodule_store_initializer(),
        }
        .init_repo(&init_settings, &repo_dir, signer)
        .await
        .map_err(|e| user_error(format!("Failed to initialize workspace: {e:?}")))?;

        let head_repo = init_repo
            .loader()
            .load_at_head(None)
            .await
            .map_err(|e| user_error(format!("Failed to load remote repository head: {e:?}")))?;

        let repo_id = allocated_ids.lock().unwrap().0.clone();
        let workspace_name = WorkspaceNameBuf::from(args.workspace_name.clone());
        if head_repo.view().get_wc_commit_id(&workspace_name).is_some() {
            return Err(user_error(format!(
                "Workspace '{}' already exists in repository '{repo_id}'. Pass a unique `--workspace-name <name>` (or use `jj server clone`) instead of reusing an existing workspace name.",
                args.workspace_name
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

        let mut tx = head_repo.start_transaction();
        let wc_commit = tx
            .repo_mut()
            .check_out(workspace_name.clone(), &head_repo.store().root_commit().await)
            .await
            .map_err(|e| user_error(format!("Failed to initialize workspace: {e:?}")))?;
        let own_wc_commit_id = wc_commit.id().clone();
        let published_repo = match tx
            .commit(format!("add workspace '{}'", workspace_name.as_symbol()))
            .await
        {
            Ok(repo) => repo,
            Err(e) => {
                if !repo_id.is_empty()
                    && let Ok(latest_repo) = head_repo.loader().load_at_head(None).await
                {
                    rollback_created_remote_workspace(
                        &latest_repo,
                        &args.server,
                        &repo_id,
                        &args.workspace_name,
                        &args.working_copy_type,
                        "forget failed init workspace",
                        &own_wc_commit_id,
                        None,
                    )
                    .await;
                }
                return Err(user_error(format!("Failed to initialize workspace: {e:?}")));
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
            let working_copy = working_copy_factory
                .init_working_copy(
                    published_repo.store().clone(),
                    canonical_dest_path.clone(),
                    working_copy_state_path.clone(),
                    own_op_id.clone(),
                    workspace_name.clone(),
                    published_repo.settings(),
                )
                .map_err(|e| user_error(format!("Failed to initialize working copy: {e:?}")))?;
            fs::write(working_copy_state_path.join("type"), working_copy.name()).map_err(|e| {
                user_error(format!("Failed to write working copy type metadata: {e}"))
            })?;
            let workspace = Workspace::new(
                &canonical_dest_path,
                canonical_repo_dir,
                working_copy,
                published_repo.loader().clone(),
            )
            .map_err(|e| user_error(format!("Failed to open initialized workspace: {e:?}")))?;
            published_repo
                .loader()
                .workspace_store()
                .add(workspace.workspace_name(), workspace.workspace_root())
                .map_err(|e| {
                    user_error(format!(
                        "Failed to register initialized workspace locally: {e:?}"
                    ))
                })?;
            jj_server_lib::index_store::index_commits(&published_repo, &index_commit_ids)
                .await
                .map_err(|e| {
                    user_error(format!("Failed to index --index-commit commits: {e:?}"))
                })?;
            Ok(())
        }
        .await;

        if let Err(err) = post_publish_res {
            if !repo_id.is_empty() {
                let latest_rollback_repo = published_repo
                    .loader()
                    .load_at_head(None)
                    .await
                    .unwrap_or(published_repo);
                rollback_created_remote_workspace(
                    &latest_rollback_repo,
                    &args.server,
                    &repo_id,
                    &args.workspace_name,
                    &args.working_copy_type,
                    "forget failed init workspace",
                    &own_wc_commit_id,
                    Some(&own_op_id),
                )
                .await;
            }
            return Err(err);
        }
        Ok(())
    }
    .await;

    if let Err(err) = init_res {
        cleanup_failed_workspace_dirs(
            dest_path,
            created_dest,
            created_dot_jj,
            first_created_dir.as_deref(),
            false,
        );
        return Err(err);
    }

    let (repo_id, project_id) = allocated_ids.lock().unwrap().clone();
    println!(
        "Initialized remote JJ Server repository (repo_id: {repo_id}, project_id: {project_id})"
    );
    Ok(())
}
