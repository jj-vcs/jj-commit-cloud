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

use std::collections::HashMap;
use std::process::ExitCode;

use jj_cli::cli_util::{CliRunner, CommandHelper};
use jj_cli::command_error::CommandError;
use jj_lib::config::{ConfigLayer, ConfigSource};
use jj_lib::store_factories::StoreFactories;
use jj_lib::workspace::WorkingCopyFactories;
use jj_server_lib::StoreFactoriesExt;
use jj_server_lib::working_copy::{JjServerWorkingCopy, JjServerWorkingCopyFactory};

mod commands;

#[derive(clap::Subcommand, Clone, Debug)]
enum CustomCommands {
    /// Manage JJ Server repositories and workspaces
    Server {
        #[command(subcommand)]
        subcommand: ServerCommands,
    },
}

#[derive(clap::Subcommand, Clone, Debug)]
enum ServerCommands {
    /// Initialize a remote JJ Server repository and local working copy
    Init(commands::init::ServerInitArgs),
    /// Clone an existing remote JJ Server repository and check out a revision
    Clone(commands::clone::ServerCloneArgs),
    /// Import commits, trees, blobs, symlinks, and branches from a Git repository
    ImportGit(commands::import_git::ImportGitArgs),
    /// Export commits, trees, blobs, symlinks, and bookmarks to a Git repository
    ExportGit(commands::export_git::ExportGitArgs),
    /// Inspect or manage server-tracked workspace states on the server
    Workspace(commands::workspace::WorkspaceArgs),
    /// Manage the local two-tier caching `jj-server-daemon` gRPC proxy
    Daemon(commands::daemon::DaemonArgs),
}

fn create_store_factories() -> StoreFactories {
    let mut factories = StoreFactories::empty();
    factories.add_jj_server();
    factories
}

fn create_working_copy_factories() -> WorkingCopyFactories {
    let mut factories = HashMap::new();
    factories.insert(
        JjServerWorkingCopy::name().to_string(),
        Box::new(JjServerWorkingCopyFactory::new())
            as Box<dyn jj_lib::working_copy::WorkingCopyFactory>,
    );
    factories
}

fn default_jj_server_config() -> ConfigLayer {
    ConfigLayer::parse(
        ConfigSource::Default,
        "snapshot.max-new-file-size = \"64MiB\"\n",
    )
    .expect("default JJ Server config layer should parse")
}

async fn run_custom_command(
    ui: &mut jj_cli::ui::Ui,
    command_helper: &CommandHelper,
    command: CustomCommands,
) -> Result<(), CommandError> {
    match command {
        CustomCommands::Server { subcommand } => match subcommand {
            ServerCommands::Init(args) => {
                commands::init::cmd_server_init(ui, command_helper, &args).await
            }
            ServerCommands::Clone(args) => {
                commands::clone::cmd_server_clone(ui, command_helper, &args).await
            }
            ServerCommands::ImportGit(args) => commands::import_git::cmd_import_git(&args).await,
            ServerCommands::ExportGit(args) => {
                commands::export_git::cmd_export_git(command_helper, &args).await
            }
            ServerCommands::Workspace(args) => {
                commands::workspace::cmd_server_workspace(ui, command_helper, &args).await
            }
            ServerCommands::Daemon(args) => commands::daemon::cmd_server_daemon(&args).await,
        },
    }
}

fn main() -> ExitCode {
    jj_server_lib::index_store::register_cli_commit_hints(std::env::args_os());
    let exit_code: ExitCode = CliRunner::init()
        .add_extra_config(default_jj_server_config())
        .add_store_factories(create_store_factories())
        .add_working_copy_factories(create_working_copy_factories())
        .add_subcommand(run_custom_command)
        .run()
        .into();
    if exit_code == ExitCode::SUCCESS {
        if let Err(err) = jj_server_lib::flush_all_write_batches() {
            eprintln!("Error: failed to flush staged jj-server writes: {err}");
            return ExitCode::FAILURE;
        }
    } else if let Err(err) = jj_server_lib::flush_all_staged_operations() {
        eprintln!("Error: failed to flush staged jj-server writes: {err}");
    }
    exit_code
}
