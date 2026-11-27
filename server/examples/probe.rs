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

//! Deploy probe for a running jj-cc-server: runs the standard gRPC health check for
//! every service and reads `GetServerInfo`, optionally requiring a build commit.
//!
//! ```text
//! cargo run -p jj-commit-cloud-server --example probe -- http://127.0.0.1:8080 \
//!     --expect-commit "$(git rev-parse HEAD)"
//! ```
//!
//! # Cross-Process and RPC Boundaries
//! Calls only the services the server leaves open without a Bearer token, so the
//! probe needs no credentials. Exits non-zero on the first failed check.

use cc_common::server_info::GetServerInfoRequest;
use cc_common::server_info::server_info_service_client::ServerInfoServiceClient;
use clap::Parser;
use tonic_health::pb::HealthCheckRequest;
use tonic_health::pb::health_check_response::ServingStatus;
use tonic_health::pb::health_client::HealthClient;

/// Health-check names the server must report as SERVING; "" is the whole server.
const SERVICES: &[&str] = &[
    "",
    "commit_cloud.backend.BackendService",
    "commit_cloud.op_store.OpStoreService",
    "commit_cloud.workspace.WorkspaceService",
    "commit_cloud.server_info.ServerInfoService",
];

#[derive(Parser)]
#[command(about = "Check a running jj-cc-server's health and build commit")]
struct Args {
    /// Server URL, e.g. http://127.0.0.1:8080
    url: String,

    /// Fail unless GetServerInfo reports exactly this build commit
    #[arg(long)]
    expect_commit: Option<String>,
}

#[tokio::main]
async fn main() {
    if let Err(e) = run(Args::parse()).await {
        eprintln!("probe failed: {e}");
        std::process::exit(1);
    }
}

async fn run(args: Args) -> Result<(), Box<dyn std::error::Error>> {
    let channel = tonic::transport::Endpoint::from_shared(args.url.clone())?
        .connect_timeout(std::time::Duration::from_secs(5))
        .connect()
        .await
        .map_err(|e| format!("cannot connect to {}: {e}", args.url))?;

    let mut health = HealthClient::new(channel.clone());
    for service in SERVICES {
        let status = health
            .check(HealthCheckRequest {
                service: service.to_string(),
            })
            .await
            .map_err(|e| format!("health check for {service:?} failed: {e}"))?
            .into_inner()
            .status();
        let name = if service.is_empty() {
            "(server)"
        } else {
            service
        };
        println!("health {name}: {status:?}");
        if status != ServingStatus::Serving {
            return Err(format!("{name} is {status:?}, expected Serving").into());
        }
    }

    let info = ServerInfoServiceClient::new(channel)
        .get_server_info(GetServerInfoRequest {})
        .await
        .map_err(|e| {
            if e.code() == tonic::Code::Unimplemented {
                "server does not implement GetServerInfo: it was built before \
                 ServerInfoService existed; redeploy an image built from a newer commit"
                    .to_string()
            } else {
                format!("GetServerInfo failed: {e}")
            }
        })?
        .into_inner();
    println!("build_commit: {}", info.build_commit);
    if let Some(expected) = args.expect_commit
        && info.build_commit != expected
    {
        return Err(format!(
            "server reports build commit {}, expected {expected}",
            info.build_commit
        )
        .into());
    }
    Ok(())
}
