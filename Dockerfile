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

# Multi-target container build for jj-server, jj-server-daemon, custom jj CLI, and xtask smoke runner.
# - Default target (`server`): minimal runtime image for Cloud Run, GKE, GCE, and Compose.
# - `--target cli`: runtime image with custom `jj`, `jj-server-daemon`, and `xtask` for containerized workflows.
# - `--target bins`: scratch export stage for extracting compiled Linux binaries (`--output ./bin`).
FROM docker.io/library/rust:bookworm AS builder

WORKDIR /app
# Omit rust-toolchain.toml so the builder uses the preinstalled rust:bookworm
# toolchain without downloading extra rustfmt/clippy components via rustup.
COPY Cargo.toml Cargo.lock ./
COPY .cargo ./.cargo
COPY common/Cargo.toml ./common/Cargo.toml
COPY lib/Cargo.toml ./lib/Cargo.toml
COPY server/Cargo.toml ./server/Cargo.toml
COPY daemon/Cargo.toml ./daemon/Cargo.toml
COPY cli/Cargo.toml ./cli/Cargo.toml
COPY testutils/Cargo.toml ./testutils/Cargo.toml
COPY xtask/Cargo.toml ./xtask/Cargo.toml

# Pre-build and cache third-party Cargo dependencies before copying workspace sources.
RUN mkdir -p common/src lib/src server/src daemon/src cli/src testutils/src xtask/src \
    && printf 'fn main() {}\n' > common/build.rs \
    && touch common/src/lib.rs lib/src/lib.rs server/src/lib.rs testutils/src/lib.rs \
    && touch daemon/src/lib.rs \
    && printf 'fn main() {}\n' > daemon/src/main.rs \
    && printf 'fn main() {}\n' > server/src/main.rs \
    && printf 'fn main() {}\n' > cli/src/main.rs \
    && printf 'fn main() {}\n' > xtask/src/main.rs \
    && cargo build --locked --release \
        -p jj-server --bin jj-server \
        -p jj-server-daemon --bin jj-server-daemon \
        -p cli --bin jj \
        -p xtask --bin xtask \
    && rm -rf common/build.rs common/src lib/src server/src daemon/src cli/src testutils/src xtask/src \
        target/release/build/jj-server* \
        target/release/.fingerprint/jj-server* \
        target/release/.fingerprint/cli* \
        target/release/.fingerprint/xtask* \
        target/release/deps/libjj_server* \
        target/release/deps/jj* \
        target/release/deps/xtask* \
        target/release/jj* \
        target/release/xtask*

COPY common ./common
COPY lib ./lib
COPY server ./server
COPY daemon ./daemon
COPY cli ./cli
COPY testutils ./testutils
COPY xtask ./xtask

# common/build.rs falls back to vendored protoc, so external protobuf-compiler is optional.
RUN rm -rf target/release/build/jj-server* target/release/build/cli* target/release/build/xtask* target/release/.fingerprint/jj-server* target/release/.fingerprint/cli* target/release/.fingerprint/xtask* \
    && find common lib server daemon cli testutils xtask -type f -exec touch {} + \
    && mkdir -p /data \
    && chmod 0700 /data \
    && cargo build --locked --release \
    -p jj-server --bin jj-server \
    -p jj-server-daemon --bin jj-server-daemon \
    -p cli --bin jj \
    -p xtask --bin xtask

FROM docker.io/library/debian:bookworm-slim AS cli
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    && mkdir -p /home/jj \
    && chown 65534:65534 /home/jj \
    && chmod 0700 /home/jj
COPY --from=builder /app/target/release/jj /usr/local/bin/jj
COPY --from=builder /app/target/release/jj-server-daemon /usr/local/bin/jj-server-daemon
COPY --from=builder /app/target/release/xtask /usr/local/bin/xtask
ENV HOME=/home/jj
USER 65534:65534
ENTRYPOINT ["jj"]

# `--target try`: one self-contained image for a first look. It adds jj-server to the client
# image and starts it on loopback inside the container before opening a shell.
FROM cli AS try
COPY --from=builder /app/target/release/jj-server /usr/local/bin/jj-server
COPY --chmod=0755 deploy/try/entrypoint.sh /usr/local/bin/jj-server-try
ENTRYPOINT ["/usr/local/bin/jj-server-try"]
CMD ["bash"]

FROM scratch AS bins
COPY --from=builder /app/target/release/jj-server /jj-server
COPY --from=builder /app/target/release/jj-server-daemon /jj-server-daemon
COPY --from=builder /app/target/release/jj /jj

FROM gcr.io/distroless/cc-debian12:nonroot AS server
COPY --from=builder --chown=65532:65532 --chmod=0700 /data /data
COPY --from=builder /app/target/release/jj-server /usr/local/bin/jj-server

USER 65532:65532
VOLUME ["/data"]
ENV HOST=0.0.0.0
ENV PORT=8080
# Leave BLOB_PATH unset so STORE_TYPE=sqlite defaults to /data/jj_server.db.blobs,
# STORE_TYPE=memory defaults to in-memory blobs, and STORE_TYPE=spanner or
# STORE_TYPE=postgres fail closed at startup unless a durable blob store
# (GCS_BUCKET, S3_BUCKET, or BLOB_PATH) or explicit BLOB_STORE=memory is configured.
# On Cloud Run (K_SERVICE set), SQLite and local filesystem blobs fail closed so this
# default SQLite image never silently runs ephemeral local storage on /data.
ENV STORE_TYPE=sqlite SQLITE_PATH=/data/jj_server.db
EXPOSE 8080

# Non-loopback HOST=0.0.0.0 fails closed unless authentication is configured via
# static Bearer tokens (JJ_SERVER_AUTH_TOKEN or JJ_SERVER_AUTH_TOKEN_FILE),
# OIDC JWT validation (JJ_SERVER_AUTH_OIDC_ISSUER + JJ_SERVER_AUTH_OIDC_AUDIENCE), or
# Kubernetes TokenReview (JJ_SERVER_AUTH_K8S_TOKENREVIEW_URL + JJ_SERVER_AUTH_K8S_TOKENREVIEW_AUD), or
# unless JJ_SERVER_ALLOW_UNAUTHENTICATED=true is set behind an authenticating proxy (for example
# Cloud Run IAM or an isolated container network).
# Server flags from `jj-server --help` read directly from environment variables,
# including HOST, PORT, METRICS_LISTEN, STORE_TYPE, BLOB_STORE, SQLITE_PATH,
# POSTGRES_URL / DATABASE_URL, SPANNER_DATABASE, BLOB_PATH, S3_BUCKET / S3_ENDPOINT,
# GCS_BUCKET / GCS_PEER_BUCKETS, and the auth variables above.
ENTRYPOINT ["/usr/local/bin/jj-server"]
