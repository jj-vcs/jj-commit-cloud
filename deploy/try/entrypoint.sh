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

# Entrypoint of the `try` container image (`docker build --target try`).
#
# Starts jj-cc-server inside the container on 127.0.0.1:8080 with SQLite metadata at
# ~/server/commit_cloud.db and file contents next to it in ~/server/commit_cloud.db.blobs,
# exports SERVER for the jj client, and then runs the requested command (an interactive
# shell by default). `smoke [flags]` runs the end-to-end check instead. Everything lives
# inside this one container and is discarded when it is removed.
set -euo pipefail

export SERVER="http://127.0.0.1:8080"
log="$HOME/server/server.log"
mkdir -p "$HOME/server"
: >"$log"
# Readiness below waits for an info-level log line, so keep it visible when RUST_LOG is set
# to a quieter level. A later directive for the same target wins in tracing's EnvFilter.
server_env=()
if [ -n "${RUST_LOG:-}" ]; then
  server_env=(env "RUST_LOG=$RUST_LOG,jj_cc_server=info")
fi
"${server_env[@]}" jj-cc-server --host 127.0.0.1 --port 8080 \
  --store-type sqlite --sqlite-path "$HOME/server/commit_cloud.db" \
  >"$log" 2>&1 &
server_pid=$!

# jj-cc-server logs "jj-cc-server listening on <addr>" once its gRPC port is bound.
ready=0
for _ in $(seq 1 150); do
  if grep -q "jj-cc-server listening on" "$log"; then
    ready=1
    break
  fi
  if ! kill -0 "$server_pid" 2>/dev/null; then
    echo "jj-cc-server exited during startup:" >&2
    cat "$log" >&2
    exit 1
  fi
  sleep 0.2
done
if [ "$ready" -ne 1 ]; then
  echo "jj-cc-server did not start listening on 127.0.0.1:8080 within 30 seconds:" >&2
  cat "$log" >&2
  exit 1
fi

if [ "${1:-}" = "smoke" ]; then
  shift
  if ! xtask smoke --jj-bin /usr/local/bin/jj --server "$SERVER" "$@"; then
    echo "smoke test failed; jj-cc-server log:" >&2
    cat "$log" >&2
    exit 1
  fi
  exit 0
fi

if [ -t 0 ]; then
  cat <<EOF
jj-cc-server is running at $SERVER (log: ~/server/server.log).
Create your first repository:

  jj cc init --server "\$SERVER" --create --repo-id hello-repo ~/ws1

EOF
fi
cd "$HOME"
exec "$@"
