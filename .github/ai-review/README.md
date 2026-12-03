# Automated first review

A trial of an automated first-pass review on pull requests. When a non-draft
PR is opened, reopened or marked ready for review, Claude Code reads the
change and posts one comment with its findings. A person still reviews every
PR; the comment is a starting point, not an approval.

## What it does

- **Read-only.** The bot posts or updates one comment per PR. It does not
  approve, request changes, push commits or set a required status.
- **Two passes, merged.** Each `[[pass]]` in `config.toml` is a separate
  review by one model. In this repository a deep pass (Opus) runs when the PR
  touches code (`risky_paths`) and a broad pass (Sonnet) always runs. Their
  findings are merged; the comment says which pass found each one.
- **Repository checklist.** The reviewer follows the review rules in
  `.agents/skills/self-review/SKILL.md` and reads the `AGENTS.md` files.
- **No verdict.** Findings are filtered (confidence, nits), deduplicated and
  capped (`max_findings`); there is no approve/reject line.

## Controls

| Action | How |
|---|---|
| Review again after pushing | Add the `ai-review` label. The bot removes it when done. If a limit stops the re-run, the bot removes the label and says why in its comment. |
| Label added while a review runs | It waits, then reviews the same head again. If a later event (for example reopen) replaces the waiting run, the label stays: remove it and add it again. |
| Stop reviews on a PR | Add the `no-ai-review` label. |
| Drafts | Never reviewed, and the `ai-review` label is ignored on a draft (it stays). Marking ready for review starts a review. |
| Pushes | Not reviewed automatically (`auto_on`), to keep costs down. |

## Limits and cost

- Per PR: at most `max_reviews_per_pr` reviews. A review does not start if
  the cost so far plus the budgets of the passes it would run exceeds
  `max_cost_per_pr_usd`, so spending stays near the cap even if every pass
  spends its whole budget (Claude Code checks the budget between turns, so a
  pass can go over by about one turn). Both are counted from the history
  kept in the bot comment; a pass that reports no cost (timeout, crash) is
  counted at its full budget.
- Per pass: `max_turns` and `max_budget_usd` (Claude Code stops the pass).
- PRs that change only `ignore_paths` (docs) are skipped unless re-run by label.
- Calibration on two past PRs: about $1 for a small PR and about $4 for a
  50,000-line PR with both passes. Cost depends more on `max_turns` than on
  diff size.
- Set a monthly spend limit on the Anthropic Console workspace that owns the
  API key; this workflow cannot enforce one across PRs.

## Security model

The aim is that PR *content* (code, description, files) cannot steer the
model into leaking secrets or posting something harmful. It does not protect
against a PR that changes the workflow itself:

- The caller workflow (`ai-review.yml`) runs from the PR's merge commit, as
  every `pull_request` workflow does. Anyone who can push a branch to this
  repository can change it in their PR and use the `ANTHROPIC_API_KEY` secret.
  Same-repository writers are trusted; that is GitHub's model too.
- "Base revision" is the PR's base branch. For a stacked PR that is another
  unmerged branch, so its config and checklist are not reviewed yet either.

Within that model:

- **Same-repository PRs only.** Forks get no secrets from GitHub anyway.
- **No GitHub token near the model.** Claude Code runs with a minimal
  environment (no `GITHUB_*` or runner variables); checkouts keep no
  credentials.
- **Reads only.** Tools `Read`, `Grep`, `Glob` in `dontAsk` mode; `--bare`
  and `--setting-sources user`, so the PR's `.claude/`, `.mcp.json` and
  `CLAUDE.md` do not load; reads outside the checkout blocked, and symlinks
  pointing outside it removed.
- **Rules from the base revision.** Config, checklist, `context_files`,
  prompt and script come from the base commit; the PR's copies are only diff.
- **Sanitized output.** The `post` job never checks out the PR. Outside code
  spans it escapes HTML, character references and link brackets, removes
  URLs, breaks @-mentions and `#123`/`GH-123` references, and it refuses to
  post a comment that matches a credential pattern.

## Setup

1. Add the repository secret `ANTHROPIC_API_KEY` (an API key from a Console
   workspace with a spend limit).
2. Create the labels `ai-review` and `no-ai-review`.
3. Merge. The workflow runs from the next PR whose base contains these files;
   until then the gate reports "review tool or config missing".

## Using it in another repository

Everything except `ai-review.yml` and `config.toml` is repository-neutral.
(`ai-review-reusable.yml`, and `ai_review.py`, `prompt.md` and `tests/` in
`.github/ai-review/`; run the tests with
`python3 -m unittest discover -s .github/ai-review/tests`).
In the other repository:

1. Add a `config.toml` (paths, checklist, passes) and the secret and labels.
2. Add a caller workflow like `ai-review.yml`, either
   - copying `ai-review-reusable.yml` and `.github/ai-review/` into that
     repository, or
   - calling this repository's reusable workflow, pinned to a commit:

     ```yaml
     uses: jj-vcs/jj-server/.github/workflows/ai-review-reusable.yml@<sha>
     with:
       config-path: .github/ai-review/config.toml
       tool-repository: jj-vcs/jj-server
       tool-ref: <same sha>
     ```

   This works while jj-server is public. If it becomes private, only
   repositories of the same owner can call it (its Settings > Actions >
   Access); others must copy the files.
   The caller's `if` names the re-run label; keep it in sync with
   `rerun_label`. The review job times out after 45 minutes, so keep
   `timeout_minutes` at 40 or less.
