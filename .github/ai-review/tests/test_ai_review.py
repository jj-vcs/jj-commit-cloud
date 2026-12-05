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

"""Tests for ai_review.py. Run: python3 -m unittest discover -s .github/ai-review/tests"""

import json
import os
import subprocess
import sys
import tempfile
import textwrap
import unittest
from pathlib import Path
from unittest import mock

TOOL = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(TOOL))

import ai_review  # noqa: E402

CONFIG = textwrap.dedent(
    """
    [review]
    ignore_paths = ["docs/**", "**/*.md"]
    risky_paths = ["server/src/**"]
    max_reviews_per_pr = 3
    max_cost_per_pr_usd = 10.0
    rubric = "rubric/SKILL.md"
    context_files = ["AGENTS.md"]

    [[pass]]
    name = "deep"
    model = "claude-opus-5-5"
    when = "risky"

    [[pass]]
    name = "broad"
    model = "claude-sonnet-5-5"
    """
)


def write_config(tmp: Path) -> Path:
    path = tmp / "config.toml"
    path.write_text(CONFIG)
    return path


def make_event(action="opened", draft=False, labels=(), fork=False, label=None, login="dev"):
    base_repo = {"full_name": "org/repo"}
    head_repo = {"full_name": "someone/repo" if fork else "org/repo"}
    event = {
        "action": action,
        "pull_request": {
            "number": 7,
            "title": "Add a thing",
            "body": "Does the thing.",
            "draft": draft,
            "labels": [{"name": n} for n in labels],
            "user": {"login": login, "type": "User"},
            "head": {"sha": "h" * 40, "repo": head_repo},
            "base": {"sha": "b" * 40, "repo": base_repo},
        },
    }
    if label:
        event["label"] = {"name": label}
    return event


class GlobTest(unittest.TestCase):
    def test_patterns(self):
        m = ai_review.matches_any
        self.assertTrue(m("docs/a/b.md", ["docs/**"]))
        self.assertTrue(m("README.md", ["**/*.md"]))
        self.assertTrue(m("server/x/README.md", ["**/*.md"]))
        self.assertTrue(m("server/src/store/mod.rs", ["server/src/**"]))
        self.assertTrue(m("Dockerfile", ["Dockerfile"]))
        self.assertFalse(m("server/Dockerfile", ["Dockerfile"]))
        self.assertFalse(m("server/src.rs", ["server/src/**"]))
        self.assertFalse(m("a/b.rs", ["*.rs"]))


class DecideTest(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp())
        self.cfg = ai_review.load_config(write_config(self.tmp))
        self.empty = {"reviews": []}

    def decide(self, event, files=("server/src/a.rs",), state=None):
        return ai_review.decide(event, self.cfg, list(files), state or self.empty)

    def test_runs_both_passes_on_risky_paths(self):
        run, _, names = self.decide(make_event())
        self.assertTrue(run)
        self.assertEqual(names, ["deep", "broad"])

    def test_runs_only_broad_pass_elsewhere(self):
        run, _, names = self.decide(make_event(), files=["cli/src/main.rs"])
        self.assertTrue(run)
        self.assertEqual(names, ["broad"])

    def test_skips(self):
        cases = {
            "fork": make_event(fork=True),
            "draft": make_event(draft=True),
            "skip label": make_event(labels=["no-ai-review"]),
            "push": make_event(action="synchronize"),
            "other label": make_event(action="labeled", label="bug"),
        }
        for name, event in cases.items():
            with self.subTest(name):
                self.assertFalse(self.decide(event)[0])

    def test_skips_bot_authors(self):
        event = make_event()
        event["pull_request"]["user"]["type"] = "Bot"
        self.assertFalse(self.decide(event)[0])

    def test_skips_docs_only_unless_forced(self):
        self.assertFalse(self.decide(make_event(), files=["docs/x.md", "README.md"])[0])
        forced = make_event(action="labeled", label="ai-review")
        self.assertTrue(self.decide(forced, files=["docs/x.md"])[0])

    def test_same_head_only_when_forced(self):
        state = {"reviews": [{"sha": "h" * 40, "cost_usd": 1.0}]}
        self.assertFalse(self.decide(make_event(action="reopened"), state=state)[0])
        forced = make_event(action="labeled", label="ai-review")
        self.assertTrue(self.decide(forced, state=state)[0])

    def test_limits_apply_even_when_forced(self):
        forced = make_event(action="labeled", label="ai-review")
        many = {"reviews": [{"sha": str(i), "cost_usd": 0.1} for i in range(3)]}
        self.assertIn("review limit", self.decide(forced, state=many)[1])
        costly = {"reviews": [{"sha": "x", "cost_usd": 5.0}]}
        self.assertIn("cost limit", self.decide(forced, state=costly)[1])

    def test_cost_limit_counts_budgets_of_the_passes_to_run(self):
        # Both passes have the default $3 budget; the cap is $10.
        spent = {"reviews": [{"sha": "x", "cost_usd": 4.5}]}
        run, reason, _ = self.decide(make_event(), state=spent)
        self.assertFalse(run)
        self.assertIn("$4.50 spent + $6.00 budget", reason)
        # Only the broad pass applies off the risky paths: 4.5 + 3 fits.
        self.assertTrue(self.decide(make_event(), files=["cli/src/main.rs"], state=spent)[0])
        self.assertTrue(self.decide(make_event(), state={"reviews": [{"sha": "x", "cost_usd": 4.0}]})[0])


class ConfigTest(unittest.TestCase):
    def test_repository_config_loads(self):
        cfg = ai_review.load_config(TOOL / "config.toml")
        self.assertEqual([p["name"] for p in cfg["passes"]], ["deep", "broad"])

    def test_rejects_config_without_passes(self):
        path = Path(tempfile.mkdtemp()) / "c.toml"
        path.write_text("[review]\n")
        with self.assertRaises(ValueError):
            ai_review.load_config(path)


class SanitizeTest(unittest.TestCase):
    def test_sanitize(self):
        z = "​"
        cases = [
            # Mentions, issue references and HTML.
            ("ping @alice #12 GH-3 <img src=x>", f"ping @{z}alice #{z}12 GH-{z}3 &lt;img src=x&gt;"),
            # Inline, nested and reference links and images: brackets escaped, URLs gone.
            ("[x](https://e.example) ![i](https://t.example/p.png)", r"\[x\]((link removed) !\[i\]((link removed)"),
            ("[a [b]](//example.com/x)", r"\[a \[b\]\]((link removed)"),
            ("see [docs]\n\n[docs]: //example.org/y", "see \\[docs\\]\n\n\\[docs\\]: (link removed)"),
            ("[x](javascript:alert(1))", r"\[x\](javascript:alert(1))"),
            # Character references stay literal; links in any case are removed.
            ("&#x40;team &commat;team HTTPS://E.EXAMPLE www.e.example/x",
             "&amp;#x40;team &amp;commat;team (link removed) (link removed)"),
            # Fences collapse to spans; an unclosed backtick is shown escaped.
            ("```\nfence\n``` and ~~~", r"` fence ` and \`"),
            ("odd ` tick <b>", r"odd \` tick &lt;b&gt;"),
            ("`` a<b `` c", "` a<b ` c"),
            # Code spans are kept as written (GitHub shows them literally).
            ("`Vec<u8>` and `&mut self`, x > y & z", "`Vec<u8>` and `&mut self`, x &gt; y &amp; z"),
            ("`@team https://x.example`", "`@team https://x.example`"),
            # A backslash cannot unpair a span; a blank line cannot end one.
            ("a\\`<b>` c", "a\\\\`<b>` c"),
            ("x `a\n\nb` y", "x `a  b` y"),
        ]
        for text, want in cases:
            with self.subTest(text):
                self.assertEqual(ai_review.sanitize(text, 500), want)
        self.assertEqual(ai_review.cell("a | b", 50), "a / b")

    def test_truncates(self):
        self.assertEqual(len(ai_review.sanitize("x" * 50, 10)), 10)

    def test_secret_patterns(self):
        self.assertIsNotNone(ai_review.find_secret("key sk-ant-api03-" + "a" * 40))
        self.assertIsNotNone(ai_review.find_secret("ghs_" + "b" * 36))
        self.assertIsNone(ai_review.find_secret("nothing to see"))


def finding(**kw):
    base = {
        "severity": "risk",
        "confidence": "high",
        "path": "server/src/a.rs",
        "line": 10,
        "title": "Unbounded spill",
        "detail": "No limit.",
    }
    base.update(kw)
    return base


class FindingsTest(unittest.TestCase):
    def setUp(self):
        self.cfg = ai_review.load_config(write_config(Path(tempfile.mkdtemp())))

    def result(self, deep, broad):
        return {
            "pr": 7,
            "head_sha": "h" * 40,
            "changed_files": ["server/src/a.rs"],
            "passes": [
                {"name": "deep", "model": "claude-opus-5-5", "ok": True, "cost_usd": 2.0, "findings": deep},
                {"name": "broad", "model": "claude-sonnet-5-5", "ok": True, "cost_usd": 1.0, "findings": broad},
            ],
        }

    def test_filters_dedupes_and_sorts(self):
        res = self.result(
            [finding(), finding(severity="doc", line=1), finding(confidence="low", line=99)],
            [
                finding(line=12, confidence="medium"),
                finding(severity="bug", path="server/src/b.rs"),
                finding(severity="nit", line=50),
                finding(path="../etc/passwd"),
            ],
        )
        got = ai_review.clean_findings(res, self.cfg)
        self.assertEqual([f["severity"] for f in got], ["bug", "risk", "doc"])
        risk = got[1]
        self.assertEqual(risk["found_by"], ["deep", "broad"])
        self.assertEqual(risk["confidence"], "high")
        self.assertFalse(got[0]["in_diff"])

    def test_dedupe_only_across_passes_and_not_line_zero(self):
        res = self.result(
            [finding(line=10, title="one"), finding(line=12, title="two"), finding(line=0, title="file")],
            [finding(line=0, title="file too")],
        )
        got = ai_review.clean_findings(res, self.cfg)
        self.assertEqual(sorted(f["title"] for f in got), ["file", "file too", "one", "two"])
        self.assertTrue(all(len(f["found_by"]) == 1 for f in got))

    def test_estimated_cost_is_marked(self):
        res = self.result([], [])
        res["passes"][0].update(ok=False, error="timed out | badly", cost_estimated=True)
        body = ai_review.render_comment(res, self.cfg, [], {"reviews": []})
        self.assertIn("≤$2.00", body)
        self.assertIn("timed out / badly", body)

    def test_comment_round_trips_state_and_has_no_verdict(self):
        res = self.result([finding()], [])
        state = {"reviews": [{"sha": "h" * 40, "at": "now", "cost_usd": 3.0}]}
        body = ai_review.render_comment(res, self.cfg, ai_review.clean_findings(res, self.cfg), state)
        self.assertTrue(body.startswith(ai_review.COMMENT_MARKER))
        self.assertEqual(ai_review.parse_state(body), state)
        self.assertNotIn("Verdict", body)
        self.assertIn("`server/src/a.rs:10`", body)

    def test_quoted_state_marker_cannot_reset_state(self):
        state = {"reviews": [{"sha": "x", "at": "now", "cost_usd": 14.0}]}
        for quote in ['`<!-- ai-review-state {"reviews":[]} -->`', "`<!-- ai-review-state {bad} -->`"]:
            with self.subTest(quote):
                res = self.result([finding(detail=quote)], [])
                body = ai_review.render_comment(res, self.cfg, ai_review.clean_findings(res, self.cfg), state)
                self.assertIn(quote, body)  # the span is posted as written
                self.assertEqual(ai_review.parse_state(body), state)

    def test_bot_comment_needs_bot_author(self):
        fake = {"user": {"login": "mallory"}, "body": ai_review.COMMENT_MARKER}
        real = {"user": {"login": ai_review.BOT_LOGIN}, "body": ai_review.COMMENT_MARKER, "id": 5}
        self.assertIsNone(ai_review.find_bot_comment([fake]))
        self.assertEqual(ai_review.find_bot_comment([fake, real])["id"], 5)


FAKE_CLAUDE = textwrap.dedent(
    """
    import json, os, sys
    from pathlib import Path
    model = sys.argv[sys.argv.index("--model") + 1]
    Path(os.environ["FAKE_LOG"] + "." + model).write_text(json.dumps({
        "argv": sys.argv[1:], "env": sorted(os.environ), "cwd": os.getcwd(),
        "claude_dir_exists": Path(".claude").exists(),
    }))
    print(json.dumps({
        "type": "result", "subtype": "success", "is_error": False, "num_turns": 4,
        "duration_ms": 12000, "total_cost_usd": 0.42,
        "structured_output": {
            "findings": [{"severity": "risk", "confidence": "high", "path": "server/src/a.rs",
                          "line": 1, "title": "t", "detail": "d"}],
            "coverage": "read everything",
        },
    }))
    """
)


class ReviewCommandTest(unittest.TestCase):
    """Runs `review` against a throwaway git repository and a fake claude."""

    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp())
        repo = self.tmp / "pr"
        repo.mkdir()

        def git(*args):
            return subprocess.run(
                ["git", "-C", str(repo), *args], check=True, capture_output=True, text=True
            ).stdout.strip()

        git("init", "-q")
        git("config", "user.email", "t@example.com")
        git("config", "user.name", "t")
        (repo / "server/src").mkdir(parents=True)
        (repo / "server/src/a.rs").write_text("fn a() {}\n")
        git("add", ".")
        git("commit", "-qm", "base")
        base = git("rev-parse", "HEAD")
        (repo / "server/src/a.rs").write_text("fn a() { b() }\n")
        (repo / ".claude").mkdir()
        (repo / ".claude/settings.json").write_text('{"hooks": {}}')
        (repo / "AGENTS.md").write_text("head rules")
        # Links a PR could commit: its own input dir pointing outside the
        # checkout, a link to a file outside it, and a harmless inner link.
        self.outside = self.tmp / "outside"
        self.outside.mkdir()
        (repo / ai_review.INPUT_DIR).symlink_to(self.outside)
        secret = self.tmp / "secret.txt"
        secret.write_text("secret")
        (repo / "leak").symlink_to(secret)
        (repo / "inner").symlink_to("server/src/a.rs")
        git("add", ".")
        git("commit", "-qm", "head")
        head = git("rev-parse", "HEAD")

        base_dir = self.tmp / "base"
        (base_dir / "rubric").mkdir(parents=True)
        (base_dir / "rubric/SKILL.md").write_text("Check things.")
        (base_dir / "AGENTS.md").write_text("base rules")
        event = make_event()
        event["pull_request"]["base"]["sha"] = base
        event["pull_request"]["head"]["sha"] = head
        event_path = self.tmp / "event.json"
        event_path.write_text(json.dumps(event))
        fake = self.tmp / "fake_claude.py"
        fake.write_text(FAKE_CLAUDE)
        wrapper = self.tmp / "claude"
        wrapper.write_text(f"#!/bin/sh\nexec {sys.executable} {fake} \"$@\"\n")
        wrapper.chmod(0o755)
        self.paths = dict(repo=repo, base=base_dir, event=event_path, claude=wrapper)

    def run_review(self, log, out):
        p = self.paths
        env = {
            "GITHUB_EVENT_PATH": str(p["event"]),
            "GITHUB_REPOSITORY": "org/repo",
            "AI_REVIEW_CLAUDE_BIN": str(p["claude"]),
            "FAKE_LOG": str(log),
            "GH_TOKEN": "ghs_" + "x" * 36,
            "GITHUB_TOKEN": "ghs_" + "y" * 36,
            "ANTHROPIC_API_KEY": "test-key",
        }
        with mock.patch.dict(os.environ, env):
            # FAKE_LOG must reach the fake; it is not in the keep list, so
            # add it there for this test only.
            with mock.patch.object(ai_review, "CLAUDE_ENV_KEEP", ai_review.CLAUDE_ENV_KEEP + ["FAKE_LOG"]):
                rc = ai_review.main(
                    [
                        "review",
                        "--config", str(write_config(self.tmp)),
                        "--pr-dir", str(p["repo"]),
                        "--base-dir", str(p["base"]),
                        "--passes", '["deep", "broad"]',
                        "--out", str(out),
                    ]
                )
        return rc

    def test_review_runs_isolated_and_records_result(self):
        p = self.paths
        log = self.tmp / "log.json"
        out = self.tmp / "out/result.json"
        self.assertEqual(self.run_review(log, out), 0)
        self.assertTrue(Path(str(log) + ".claude-sonnet-5-5").exists())
        called = json.loads(Path(str(log) + ".claude-opus-5-5").read_text())
        self.assertEqual(called["argv"][called["argv"].index("--max-turns") + 1], "50")
        argv = called["argv"]
        for flag in ["--bare", "--strict-mcp-config", "--no-session-persistence", "--disable-slash-commands"]:
            self.assertIn(flag, argv)
        disallowed = argv[argv.index("--disallowedTools") + 1 : argv.index("--permission-mode")]
        for tool in ["Bash", "Edit", "Write", "WebFetch", "WebSearch", "mcp__*"]:
            self.assertIn(tool, disallowed)
        self.assertEqual(Path(argv[argv.index("--append-system-prompt-file") + 1]), ai_review.TOOL_DIR / "prompt.md")
        settings = json.loads(Path(argv[argv.index("--settings") + 1]).read_text())
        self.assertTrue(settings["disableAllHooks"])
        self.assertTrue(settings["permissions"]["blockReadsOutsideWorkingDirectories"])
        self.assertEqual(argv[argv.index("--setting-sources") + 1], "user")
        self.assertEqual(argv[argv.index("--tools") + 1], "Read,Grep,Glob")
        self.assertEqual(argv[argv.index("--permission-mode") + 1], "dontAsk")
        self.assertNotIn("GH_TOKEN", called["env"])
        self.assertNotIn("GITHUB_TOKEN", called["env"])
        self.assertNotIn("GITHUB_EVENT_PATH", called["env"])
        self.assertIn("ANTHROPIC_API_KEY", called["env"])
        self.assertFalse(called["claude_dir_exists"])
        self.assertEqual(Path(called["cwd"]).resolve(), p["repo"].resolve())

        inp = p["repo"] / ai_review.INPUT_DIR
        self.assertIn("fn a() { b() }", (inp / "diff.patch").read_text())
        self.assertEqual((inp / "rubric.md").read_text(), "Check things.")
        self.assertIn("server/src/a.rs", (inp / "changed-files.txt").read_text().splitlines())

        result = json.loads(out.read_text())
        self.assertEqual([r["name"] for r in result["passes"]], ["deep", "broad"])
        self.assertTrue(all(r["ok"] for r in result["passes"]))
        self.assertEqual(result["passes"][0]["cost_usd"], 0.42)

    def test_links_and_rules_from_the_pr_are_not_trusted(self):
        p = self.paths
        log = self.tmp / "log.json"
        self.assertEqual(self.run_review(log, self.tmp / "out/result.json"), 0)
        inp = p["repo"] / ai_review.INPUT_DIR
        # The committed input-dir link was replaced; nothing was written outside.
        self.assertFalse(inp.is_symlink())
        self.assertEqual(list(self.outside.iterdir()), [])
        self.assertFalse((p["repo"] / "leak").exists() or (p["repo"] / "leak").is_symlink())
        self.assertTrue((p["repo"] / "inner").is_symlink())
        # Rules come from the base checkout, not the PR's edited copy.
        self.assertEqual((inp / "rules/AGENTS.md").read_text(), "base rules")
        argv = json.loads(Path(str(log) + ".claude-opus-5-5").read_text())["argv"]
        self.assertIn(f"{ai_review.INPUT_DIR}/rules/AGENTS.md", argv[argv.index("-p") + 1])

    def test_symlink_loops_are_removed(self):
        root = self.tmp / "loops"
        root.mkdir()
        (root / "a").symlink_to("a")
        (root / "b").symlink_to("c")
        (root / "c").symlink_to("b")
        (root / "ok").symlink_to("a")
        real = Path.resolve

        def resolve_312(path, strict=False):
            # Python 3.12 raises on a loop; 3.13 does not. Behave like 3.12.
            if path.name in ("a", "b", "c", "ok"):
                raise RuntimeError("Symlink loop")
            return real(path, strict)

        with mock.patch.object(Path, "resolve", resolve_312):
            ai_review.remove_escaping_symlinks(root)
        self.assertEqual(sorted(x.name for x in root.iterdir()), [])

    def test_claude_link_is_removed_without_touching_its_target(self):
        target = self.tmp / "elsewhere"
        target.mkdir()
        (target / "keep.txt").write_text("x")
        link = self.tmp / "link"
        link.symlink_to(target)
        ai_review.remove_path(link)
        self.assertFalse(link.is_symlink())
        self.assertTrue((target / "keep.txt").exists())


class RunPassTest(unittest.TestCase):
    PASS = {"name": "deep", "model": "claude-opus-5-5", "effort": "medium", "max_turns": 5, "max_budget_usd": 4.0}

    def run_pass(self, **sub):
        work = Path(tempfile.mkdtemp())
        (work / "findings-schema.json").write_text("{}")
        with mock.patch.object(ai_review.subprocess, "run", **sub):
            return ai_review.run_pass(self.PASS, "prompt", work, work, 60)

    def test_timed_out_pass_counts_its_budget(self):
        r = self.run_pass(side_effect=subprocess.TimeoutExpired("claude", 60))
        self.assertFalse(r["ok"])
        self.assertEqual(r["cost_usd"], 4.0)
        self.assertTrue(r["cost_estimated"])

    def test_crashed_pass_counts_its_budget(self):
        proc = subprocess.CompletedProcess([], 1, stdout="boom", stderr="trace")
        r = self.run_pass(return_value=proc)
        self.assertEqual((r["ok"], r["cost_usd"]), (False, 4.0))
        self.assertIn("no JSON", r["error"])

    def test_error_result_uses_reported_cost_and_text(self):
        out = {"type": "result", "subtype": "success", "is_error": True, "result": "Not logged in", "total_cost_usd": 0}
        r = self.run_pass(return_value=subprocess.CompletedProcess([], 1, stdout=json.dumps(out), stderr=""))
        self.assertEqual((r["ok"], r["cost_usd"], r["cost_estimated"]), (False, 0.0, False))
        self.assertEqual(r["error"], "Not logged in")


class GateTest(unittest.TestCase):
    def gate(self, event, comments=(), current_labels=None):
        tmp = Path(tempfile.mkdtemp())
        (tmp / "event.json").write_text(json.dumps(event))
        out = tmp / "out"
        env = {
            "GITHUB_EVENT_PATH": str(tmp / "event.json"),
            "GITHUB_REPOSITORY": "org/repo",
            "GH_TOKEN": "t",
            "GITHUB_OUTPUT": str(out),
        }

        def pages(url, token):
            if url.endswith("/files"):
                return [{"filename": "server/src/a.rs"}]
            if url.endswith("/labels"):
                return current_labels if current_labels is not None else event["pull_request"]["labels"]
            return list(comments)

        with mock.patch.dict(os.environ, env), mock.patch.object(ai_review, "gh_paginate", side_effect=pages):
            self.assertEqual(ai_review.main(["gate", "--config", str(write_config(tmp))]), 0)
        return dict(line.split("=", 1) for line in out.read_text().splitlines())

    def test_runs(self):
        out = self.gate(make_event())
        self.assertEqual((out["run"], out["rerun_skipped"]), ("true", "false"))
        self.assertEqual(json.loads(out["passes"]), ["deep", "broad"])

    def test_refused_rerun_is_reported(self):
        state = '{"reviews":[{"sha":"x","cost_usd":9.0}]}'
        bot = {"user": {"login": ai_review.BOT_LOGIN}, "body": ai_review.COMMENT_MARKER + f"\n<!-- ai-review-state {state} -->"}
        out = self.gate(make_event(action="labeled", label="ai-review", labels=["ai-review"]), [bot])
        self.assertEqual((out["run"], out["rerun_skipped"]), ("false", "true"))
        self.assertIn("cost limit", out["reason"])
        self.assertIn("> $10.00", out["reason"])  # raw; post escapes it once

    def test_label_already_used_by_an_earlier_run(self):
        # Created with the label: the `opened` run reviewed and removed it.
        event = make_event(action="labeled", label="ai-review", labels=["ai-review"])
        out = self.gate(event, current_labels=[])
        self.assertEqual((out["run"], out["rerun_skipped"]), ("false", "false"))
        self.assertIn("already used", out["reason"])
        self.assertEqual(self.gate(event)["run"], "true")

    def test_no_note_on_opted_out_pr(self):
        out = self.gate(make_event(action="labeled", label="ai-review", labels=["ai-review", "no-ai-review"]))
        self.assertEqual((out["run"], out["rerun_skipped"]), ("false", "false"))


class PaginateTest(unittest.TestCase):
    def test_follows_next_links(self):
        pages = {
            "/x?per_page=100": ([1, 2], '<https://api.example/x?page=2>; rel="next", <https://api.example/x?page=3>; rel="last"'),
            "https://api.example/x?page=2": ([3], '<https://api.example/x?page=1>; rel="prev"'),
        }
        with mock.patch.object(ai_review, "gh_request", side_effect=lambda m, url, t: pages[url]):
            self.assertEqual(ai_review.gh_paginate("/x", "t"), [1, 2, 3])


class PostCommandTest(unittest.TestCase):
    def run_post(self, findings, existing=None, labels=()):
        tmp = Path(tempfile.mkdtemp())
        event = make_event(labels=labels)
        (tmp / "event.json").write_text(json.dumps(event))
        result = {
            "pr": 7,
            "head_sha": "h" * 40,
            "changed_files": ["server/src/a.rs"],
            "passes": [{"name": "broad", "model": "claude-sonnet-5-5", "ok": True, "cost_usd": 0.5, "findings": findings}],
        }
        (tmp / "result.json").write_text(json.dumps(result))
        calls = []

        def fake_request(method, url, token, data=None):
            calls.append((method, url, data))
            return None, ""

        env = {"GITHUB_EVENT_PATH": str(tmp / "event.json"), "GITHUB_REPOSITORY": "org/repo", "GH_TOKEN": "t"}
        with mock.patch.dict(os.environ, env), mock.patch.object(
            ai_review, "gh_paginate", return_value=existing or []
        ), mock.patch.object(ai_review, "gh_request", side_effect=fake_request):
            rc = ai_review.main(["post", "--config", str(write_config(tmp)), "--result", str(tmp / "result.json")])
        return rc, calls

    def test_creates_comment_and_removes_rerun_label(self):
        rc, calls = self.run_post([finding()], labels=["ai-review"])
        self.assertEqual(rc, 0)
        self.assertEqual(calls[0][0], "POST")
        self.assertIn("ai-review-state", calls[0][2]["body"])
        self.assertEqual(calls[1][0], "DELETE")
        self.assertTrue(calls[1][1].endswith("/labels/ai-review"))

    def test_updates_existing_comment_and_keeps_history(self):
        old = ai_review.COMMENT_MARKER + '\n<!-- ai-review-state {"reviews":[{"sha":"old","cost_usd":1.5}]} -->'
        existing = [{"id": 99, "user": {"login": ai_review.BOT_LOGIN}, "body": old}]
        rc, calls = self.run_post([finding()], existing=existing)
        self.assertEqual(rc, 0)
        method, url, data = calls[0]
        self.assertEqual(method, "PATCH")
        self.assertTrue(url.endswith("/issues/comments/99"))
        self.assertEqual([r["sha"] for r in ai_review.parse_state(data["body"])["reviews"]], ["old", "h" * 40])

    def run_skipped(self, existing=None, labels=("ai-review",)):
        tmp = Path(tempfile.mkdtemp())
        (tmp / "event.json").write_text(json.dumps(make_event(action="labeled", label="ai-review", labels=labels)))
        calls = []
        env = {"GITHUB_EVENT_PATH": str(tmp / "event.json"), "GITHUB_REPOSITORY": "org/repo", "GH_TOKEN": "t"}
        with mock.patch.dict(os.environ, env), mock.patch.object(
            ai_review, "gh_paginate", return_value=existing or []
        ), mock.patch.object(ai_review, "gh_request", side_effect=lambda m, u, t, d=None: calls.append((m, u, d))):
            rc = ai_review.main(
                ["post", "--config", str(write_config(tmp)), "--skipped-reason", "cost limit: @x spent + $6 > $10"]
            )
        return rc, calls

    def test_skipped_rerun_creates_note_and_removes_label(self):
        rc, calls = self.run_skipped()
        self.assertEqual(rc, 0)
        method, _, data = calls[0]
        self.assertEqual(method, "POST")
        self.assertTrue(data["body"].startswith(ai_review.COMMENT_MARKER))
        self.assertIn("was skipped: cost limit", data["body"])
        self.assertNotIn("@x", data["body"])
        self.assertIn("$6 &gt; $10", data["body"])  # escaped once, not &amp;gt;
        self.assertEqual(ai_review.parse_state(data["body"]), {"reviews": []})
        self.assertEqual(calls[1][0], "DELETE")

    def test_skipped_rerun_replaces_note_and_keeps_history(self):
        cfg = ai_review.load_config(write_config(Path(tempfile.mkdtemp())))
        res = {"pr": 7, "head_sha": "h" * 40, "changed_files": [], "passes": [
            {"name": "broad", "model": "claude-sonnet-5-5", "ok": True, "cost_usd": 1.5, "findings": []}]}
        rendered = ai_review.render_comment(res, cfg, [], {"reviews": [{"sha": "old", "cost_usd": 1.5}]})
        old = ai_review.with_note(ai_review.with_note(rendered, "older note"), "old note")
        existing = [{"id": 99, "user": {"login": ai_review.BOT_LOGIN}, "body": old}]
        rc, calls = self.run_skipped(existing=existing)
        self.assertEqual(rc, 0)
        method, url, data = calls[0]
        self.assertEqual(method, "PATCH")
        self.assertNotIn("old note", data["body"])
        self.assertEqual(data["body"].count(ai_review.NOTE_MARKER), 1)
        self.assertIn("No findings", data["body"])
        self.assertEqual(ai_review.parse_state(data["body"])["reviews"][0]["sha"], "old")
        self.assertIsNotNone(ai_review.find_bot_comment([{**existing[0], "body": data["body"]}]))
        lines = data["body"].split("\n")
        # A blockquote paragraph after the heading, not a raw HTML block, and
        # replacing notes does not pile up blank lines.
        self.assertEqual(lines[1:3], ["### Automated review", ""])
        self.assertTrue(lines[3].startswith("> Re-run requested"))
        self.assertEqual(lines[4], "")
        self.assertTrue(lines[5].startswith("Head "))

    def test_history_marks_estimated_costs(self):
        res = {"pr": 7, "head_sha": "h" * 40, "changed_files": [], "passes": [
            {"name": "broad", "model": "claude-sonnet-5-5", "ok": False, "cost_usd": 3.0, "cost_estimated": True}]}
        cfg = ai_review.load_config(write_config(Path(tempfile.mkdtemp())))
        state = {"reviews": [{"sha": "h" * 40, "at": "now", "cost_usd": 3.0, "estimated": True}]}
        body = ai_review.render_comment(res, cfg, [], state)
        self.assertEqual(body.count("≤$3.00"), 3)  # header, pass table, history

    def test_refuses_to_post_a_secret(self):
        rc, calls = self.run_post([finding(detail="the key is sk-ant-api03-" + "z" * 40)])
        self.assertEqual(rc, 1)
        self.assertEqual(calls, [])


if __name__ == "__main__":
    unittest.main()
