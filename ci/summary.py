#!/usr/bin/env python3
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

"""Writes summary.json for one ci/pipeline run from the TSV files it keeps.

ci/pipeline is a shell script and the build/test VM has no jq yet, so this
helper only turns tab-separated rows into JSON; it holds no pipeline logic.
DEV-218 replaces it with jq.

repos.tsv:  name, requested revision, commit id (empty if never resolved)
stages.tsv: number, name, status, started_at, ended_at, duration_s, log
            (the last four are empty for stages that did not run)
"""

import argparse
import json
import sys


def read_tsv(path, columns):
    rows = []
    with open(path, encoding="utf-8") as f:
        for line in f:
            line = line.rstrip("\n")
            if not line:
                continue
            fields = line.split("\t")
            if len(fields) != columns:
                sys.exit(f"{path}: expected {columns} fields, got {len(fields)}: {line!r}")
            rows.append(fields)
    return rows


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--status", required=True, choices=["passed", "failed"])
    parser.add_argument("--started-at", required=True)
    parser.add_argument("--ended-at", required=True)
    parser.add_argument("--duration-s", required=True, type=int)
    parser.add_argument("--repos", required=True, help="path to repos.tsv")
    parser.add_argument("--stages", required=True, help="path to stages.tsv")
    parser.add_argument("--out", required=True, help="path of summary.json to write")
    args = parser.parse_args()

    repos = {
        name: {"requested": requested, "commit": commit or None}
        for name, requested, commit in read_tsv(args.repos, 3)
    }

    stages = []
    for number, name, status, started, ended, duration, log in read_tsv(args.stages, 7):
        stage = {"n": int(number), "name": name, "status": status}
        if status != "not_run":
            stage.update(
                started_at=started,
                ended_at=ended,
                duration_s=int(duration),
                log=log,
            )
        stages.append(stage)

    summary = {
        "run_id": args.run_id,
        "status": args.status,
        "started_at": args.started_at,
        "ended_at": args.ended_at,
        "duration_s": args.duration_s,
        "repos": repos,
        "stages": stages,
    }
    with open(args.out, "w", encoding="utf-8") as f:
        json.dump(summary, f, indent=2)
        f.write("\n")


if __name__ == "__main__":
    main()
