# syntax=docker/dockerfile:1.7
#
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
#
# Image for jj-cc-server. Build from the repository root, naming the source
# commit (required; GetServerInfo reports it):
#   docker buildx build --build-arg BUILD_COMMIT="$(git rev-parse HEAD)" -t jj-cc-server .
#
# Base images are pinned by digest so two builds of the same commit use the same
# inputs. To move to newer images, refresh both digests with
#   docker buildx imagetools inspect <image> --format '{{.Manifest.Digest}}'
# Every stage uses the same Rust image, as cargo-chef requires.

ARG RUST_IMAGE=rust:1-bookworm@sha256:75d26c23c24cc6ea1cdabf0714a6bff8fd7bf3248716043fd7ae86dac7f41b94
ARG RUNTIME_IMAGE=debian:bookworm-slim@sha256:e67eeead736ff7bbe258ef088bff683635c561b1fcfefad0806c1df4ab49ce0e
ARG CARGO_CHEF_VERSION=0.1.78

# ---------------------------------------------------------------- chef
FROM ${RUST_IMAGE} AS chef
ARG CARGO_CHEF_VERSION
# Use the toolchain baked into the pinned image. Otherwise rust-toolchain.toml
# (channel = "stable") makes rustup download whatever stable is current at
# build time, which defeats the digest pin and costs a download per build.
ENV RUSTUP_TOOLCHAIN=${RUST_VERSION}
# protoc is needed by tonic-build in cc-common/build.rs
RUN apt-get update \
 && apt-get install -y --no-install-recommends protobuf-compiler \
 && rm -rf /var/lib/apt/lists/* \
 && cargo install cargo-chef --locked --version "${CARGO_CHEF_VERSION}"
WORKDIR /app

# -------------------------------------------------------- build-commit
# Checks the BUILD_COMMIT build argument in a stage of its own. BuildKit runs it
# alongside the Rust stages, so a missing value stops the build at once rather
# than after the dependency build, and the commit id stays out of the dependency
# layer's cache key.
FROM ${RUNTIME_IMAGE} AS build-commit
ARG BUILD_COMMIT
# Accepts only a full SHA-1 or SHA-256 id: the deploy probe compares the served
# id with `git rev-parse HEAD` exactly. `case` checks the whole value, so an
# embedded newline is rejected rather than matched line by line.
RUN case "${BUILD_COMMIT:-}" in \
      *[!0-9a-f]*) valid=no ;; \
      *) case "${#BUILD_COMMIT}" in 40|64) valid=yes ;; *) valid=no ;; esac ;; \
    esac; \
    if [ "${valid}" != yes ]; then \
      echo "error: build argument BUILD_COMMIT must be the full source commit id (40 or 64 lowercase hex digits), got '${BUILD_COMMIT:-}'." >&2; \
      echo "hint: docker buildx build --build-arg BUILD_COMMIT=\"\$(git rev-parse HEAD)\" ..." >&2; \
      exit 1; \
    fi \
 && printf '%s' "${BUILD_COMMIT}" > /build-commit

# ------------------------------------------------------------- planner
# Produces recipe.json: only Cargo.toml files + Cargo.lock.
# It changes only when dependencies change, so the next stage stays cached.
FROM chef AS planner
COPY . .
RUN cargo chef prepare --recipe-path recipe.json

# ------------------------------------------------------------- builder
FROM chef AS builder
COPY --from=planner /app/recipe.json recipe.json
# Dependency layer: rebuilt only when recipe.json changes.
RUN cargo chef cook --release --locked --recipe-path recipe.json \
      --package jj-commit-cloud-server --bin jj-cc-server
# Application layer: rebuilt on every source change. JJ_CC_BUILD_COMMIT is
# compiled into the binary and served by GetServerInfo.
COPY --from=build-commit /build-commit /build-commit
COPY . .
RUN JJ_CC_BUILD_COMMIT="$(cat /build-commit)" \
    cargo build --release --locked --package jj-commit-cloud-server --bin jj-cc-server

# ------------------------------------------------------------- runtime
FROM ${RUNTIME_IMAGE} AS runtime
# ca-certificates: TLS to Cloud Spanner when --store-type spanner is used
RUN apt-get update \
 && apt-get install -y --no-install-recommends ca-certificates \
 && rm -rf /var/lib/apt/lists/* \
 && groupadd --system --gid 10001 jjcc \
 && useradd --system --uid 10001 --gid jjcc --home-dir /data --no-create-home jjcc \
 && mkdir -p /data/blobs && chown -R jjcc:jjcc /data

COPY --from=builder /app/target/release/jj-cc-server /usr/local/bin/jj-cc-server
COPY --chmod=0755 docker/docker-entrypoint.sh /usr/local/bin/docker-entrypoint.sh

USER 10001:10001
WORKDIR /data
VOLUME ["/data"]
EXPOSE 8080

# Defaults; override with -e. The port comes from JJ_CC_PORT, else Cloud Run's
# PORT, else 8080. No default for SPANNER_DATABASE on purpose: the server must
# fail loudly when spanner is chosen without a database.
#
# Binding 0.0.0.0 requires JJ_CC_SERVER_AUTH_TOKEN, JJ_CC_SERVER_AUTH_TOKEN_FILE,
# or JJ_CC_ALLOW_UNAUTHENTICATED=true (for example behind Cloud Run IAM or IAP);
# without one of them the server refuses to start.
#
# File contents go to /data/blobs in the volume. Override BLOB_PATH, or set
# BLOB_STORE (e.g. BLOB_STORE=memory for throwaway emulator deployments) or
# GCS_BUCKET; the spanner store refuses to start without one of them.
ENV JJ_CC_HOST=0.0.0.0 \
    JJ_CC_STORE_TYPE=sqlite \
    JJ_CC_SQLITE_PATH=/data/commit_cloud.db \
    BLOB_PATH=/data/blobs \
    RUST_LOG=jj_cc_server=info

ARG BUILD_COMMIT
LABEL org.opencontainers.image.revision="${BUILD_COMMIT}"

ENTRYPOINT ["/usr/local/bin/docker-entrypoint.sh"]
CMD ["serve"]
