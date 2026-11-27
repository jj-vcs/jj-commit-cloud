#!/bin/sh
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

# Entrypoint for the jj-cc-server image.
#
#   docker run IMAGE                  -> serve with the JJ_CC_* defaults
#   docker run IMAGE serve [ARGS...]  -> same, extra ARGS appended
#   docker run IMAGE --store-type ... -> raw server flags
#   docker run IMAGE id -u            -> any other command runs as is
#
# `exec` replaces the shell, so jj-cc-server becomes PID 1 and receives
# the stop signal from `docker stop` directly.
set -eu

if [ "$#" -eq 0 ] || [ "$1" = "serve" ]; then
    [ "$#" -gt 0 ] && shift

    # Cloud Run injects PORT; an explicit JJ_CC_PORT still wins.
    set -- --host "${JJ_CC_HOST}" --port "${JJ_CC_PORT:-${PORT:-8080}}" \
           --store-type "${JJ_CC_STORE_TYPE}" "$@"

    if [ "${JJ_CC_STORE_TYPE}" = "sqlite" ]; then
        set -- "$@" --sqlite-path "${JJ_CC_SQLITE_PATH}"
    fi
    # For spanner the server reads SPANNER_DATABASE itself and exits non-zero
    # with a message naming it when the variable is unset.
    exec /usr/local/bin/jj-cc-server "$@"
fi

case "$1" in
    -*) exec /usr/local/bin/jj-cc-server "$@" ;;
    *)  exec "$@" ;;
esac
