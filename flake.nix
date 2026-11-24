{
  # Development shell for jj-commit-cloud, for the developers who use Nix.
  #
  #   nix develop          # or, with direnv: echo 'use flake' > .envrc && direnv allow
  #   cargo build
  #   cargo test
  #
  # The Rust toolchain comes from rust-toolchain.toml, as it does for rustup
  # users: the latest stable release in flake.lock. Run `nix flake update` to
  # move to a newer one.
  description = "jj-commit-cloud: jj sync server, development shell";

  inputs = {
    nixpkgs.url = "github:NixOS/nixpkgs/nixos-unstable";
    rust-overlay = {
      url = "github:oxalica/rust-overlay";
      inputs.nixpkgs.follows = "nixpkgs";
    };
  };

  outputs = {
    nixpkgs,
    rust-overlay,
    ...
  }: let
    systems = ["x86_64-linux" "aarch64-linux"];
    forAllSystems = f:
      nixpkgs.lib.genAttrs systems (system:
        f (import nixpkgs {
          inherit system;
          overlays = [(import rust-overlay)];
        }));
  in {
    devShells = forAllSystems (pkgs: let
      # Everything rust-toolchain.toml asks for, plus the sources and
      # rust-analyzer for editors.
      toolchain = (builtins.fromTOML (builtins.readFile ./rust-toolchain.toml)).toolchain;
      rust = pkgs.rust-bin.fromRustupToolchain (toolchain
        // {
          components = (toolchain.components or []) ++ ["rust-src" "rust-analyzer"];
        });
    in {
      default = pkgs.mkShell {
        packages = [
          rust
          pkgs.cargo-nextest
          pkgs.git # tests run git init and git import
        ];
      };
    });
  };
}
