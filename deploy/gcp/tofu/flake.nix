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

# A shell with everything README.md needs: Rust to build the jj client, OpenTofu, gcloud with
# gke-gcloud-auth-plugin, kubectl, a current bash to run up.sh and down.sh, openssl for the
# token, and git. From the repository root:
#
#   nix develop ./deploy/gcp/tofu
{
  description = "Tools to build the jj client and run the jj-commit-cloud GKE setup";

  inputs.nixpkgs.url = "github:NixOS/nixpkgs/nixos-unstable";

  outputs = { nixpkgs, ... }:
    let
      systems = [ "x86_64-linux" "aarch64-linux" "x86_64-darwin" "aarch64-darwin" ];
      forAllSystems = f: nixpkgs.lib.genAttrs systems (system: f nixpkgs.legacyPackages.${system});
    in
    {
      devShells = forAllSystems (pkgs: {
        default = pkgs.mkShell {
          packages = [
            pkgs.bashInteractive
            pkgs.cargo
            pkgs.rustc
            pkgs.git
            (pkgs.google-cloud-sdk.withExtraComponents [
              pkgs.google-cloud-sdk.components.gke-gcloud-auth-plugin
            ])
            pkgs.kubectl
            pkgs.opentofu
            pkgs.openssl
          ];
        };
      });
    };
}
