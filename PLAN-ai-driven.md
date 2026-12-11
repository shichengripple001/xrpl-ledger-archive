# Plan: running this project with AI agents

Draft, 2026-12-10. Nothing in this plan is built yet except what "In place today" lists.

Covers both repos: the archive tools (`xrpl-ledger-archive`) and serving (`xrpl-router`, plus the
`--archive` xrpld patch). The idea: agents do the routine work unattended, every change is proven
by a check that needs no person, and a human decides only what cannot be undone or is a matter of
what we want.

## In place today

| What | Where |
|---|---|
| Router answers compared with a real xrpld; mainnet requests replayed against a reference | `xrpl-router/e2e/` (started by hand over SSM) |
| Chunks verified by hash; import stops on anything it does not know | archive tools |
| Daily check of xrpld's transaction and field types, emails on failure | `tools/watch_protocol.py`, `.github/workflows/protocol-watch.yml` |
| Written behaviour and procedures | `TESTPLAN.md`, `UPGRADES.md`, `RESULTS.md`, READMEs |

## Where agents run

| Job | Where | Access |
|---|---|---|
| Code changes, review, unit tests | GitHub Actions in the repo | The repo and an Anthropic API key (repo secret). No AWS, no servers. |
| End-to-end tests against real xrpld nodes | A self-hosted runner inside the test network | An AWS role limited to test machines. No route or credentials to mainnet. |
| Anything on mainnet servers | Not automatic: a session a person starts | The agent prepares a script and a dry-run report; a person runs or approves it. |

## How a change arrives

1. A trigger fires: the schedule, a failed watcher run, a new xrpld release, a failed test.
2. A workflow starts an agent with the trigger's output as its instructions.
3. The agent makes the change on a branch, runs the build and tests, and opens a pull request
   through the Claude GitHub App (so CI runs on the PR). The PR states what triggered it, what
   changed and the test output.
4. If it cannot fix it, it still opens a PR or an issue saying what it tried.
5. A person reviews and merges. Nothing reaches `main` otherwise.

## Guardrails

Enforced by the systems around the agent, not by its instructions.

| Area | Rule |
|---|---|
| Reach | Each place holds only the credentials its job needs. Nothing unattended holds mainnet access. Runner network limited to GitHub, the Anthropic API and build dependencies. |
| `main` | Branch protection: no direct or force pushes, PR with passing checks and a human approval, no bypass for admins, the bot cannot approve or merge its own PR. |
| Sensitive files | CODEOWNERS review for `.github/workflows/`, `build.sh`, `tools/watch_protocol.py`, `XRPLD_VERSION`, test expectations. An agent must not fix a failing check by weakening it. |
| Scope | Each job lists the files it may touch; the workflow rejects a diff outside them. |
| Triggers | Schedule and the owner's own actions only. Never a stranger's PR, issue or comment (the repos are public). |
| Input | Instructions come from the workflow file. Downloaded content (xrpld source, web pages) is data. |
| Run limits | Time and turn limit per run, one open agent PR per problem, monthly spending cap on the API key. |
| Tests | Agents may add tests, not delete or loosen them; CI flags removed tests. |
| Never | Touch mainnet or AWS resources, merge, release, deploy, delete data, handle secrets other than its own key. |
| Record | Actions logs are kept; the PR is the audit trail. |

## Where a person is involved

| Decides before | Is told after | Not needed |
|---|---|---|
| Design and trade-offs | An agent gave up or is unsure | Writing code, tests, docs |
| Every merge to `main` | Daily compare found a difference | Builds, unit tests, e2e on test machines |
| Changes to the checks themselves | Report for a new xrpld release | The daily watcher |
| AWS and infrastructure | Alerts: node down, errors, import stopped | Read-only investigation |
| Mainnet: cutover, nodes, deploys | | First-pass PR review |
| Money, credentials, deleting anything | | |

Keep each agent PR small and single-purpose so review stays real. A job may earn the right to
merge itself after a run of correct PRs (candidate: adding a transaction type); never for the
sensitive files.

## Models

Smallest model that does the job reliably; strongest where a wrong answer is expensive or hard to
see. Model IDs are pinned in each workflow and changed on purpose.

| Task | Model |
|---|---|
| Design; protocol-sensitive code (`meta_decode.rs`, importer, router paging); investigating failures | Strongest (Opus 5.5 or Fable 5.2) |
| Final bug review of a PR | Strongest, in a fresh session that sees only the diff |
| Routine code, tests, docs, scripts; xrpld upgrade run | Sonnet 5.5 |
| Sorting compare differences, summarising logs, labelling | Haiku 5.5, Sonnet 5.5 for the unclear ones |
| Watcher, file-scope check, limits | No model: plain scripts |

A job that fails twice is rerun on the strongest model, then handed to a person.

## Coordination

Two layers.

**Code layer (always).** GitHub Actions workflows start jobs, pick the model from the table,
enforce the limits and the escalation rule, and record the result. No model decides access.

**Coordinator agent (only for tasks too big for one agent).** Strongest model.

- Splits the task into independent pieces, each with a "done" check.
- Writes each worker's brief: goal, files, what is ruled out, how it will be checked.
- Workers do not talk to each other; one writer per file (or one git worktree each).
- Checks results itself (runs the tests, reads the diff), integrates, opens one PR.
- Task list, status and decisions live in a plan file in the repo, so a new session can continue.
- A separate reviewer session checks the final diff.
- Runs inside the code layer's limits; cannot grant access or merge.

Single-file jobs use one agent, no coordinator.

## Steps

| # | Step | Needs from a person |
|---|---|---|
| 1 | Branch protection and CODEOWNERS on both repos | Turn on in GitHub settings |
| 2 | Watcher failure starts an agent that opens the fix PR | Install the Claude GitHub App; add the API key secret; set a spending cap |
| 3 | File-scope and removed-test checks in CI | Review |
| 4 | Test environment CI can start (small ranges, xrpld in containers or a self-hosted runner) | Approve the AWS machine and role, if a runner |
| 5 | e2e and replay run on every PR | Review |
| 6 | xrpld release pipeline: re-apply the patch, build, run `UPGRADES.md` checks, report | Decide rollout |
| 7 | Daily compare of sampled live requests against a reference, differences filed as issues | Approve sampling mainnet traffic |
| 8 | Operations as scripts with a dry-run mode: add a range, replace a node, import a chunk | Run or approve each |
| 9 | First coordinator task: the NFT index (`xrla-index` NFT table, decoder, Clio comparison) | Review the PR |

## Missing

What does not exist yet, or is not decided:

1. No test environment CI can reach (step 4). Everything after depends on it.
2. No CI at all on either repo beyond the daily watcher: no build, test or lint on a PR.
3. Branch protection and CODEOWNERS are not set; changes go straight to `main`.
4. No API key, app install or spending cap; where the key is billed is undecided.
5. Runner rules for the AWS account are unknown.
6. No measurements for the model choices; the table is a starting guess.
7. No definition of "correct" for the daily compare (which differences are expected).
8. No operations scripts with a dry-run mode; operations were done by hand in sessions.
9. No monitoring or alerting on the router and nodes for agents to react to.
10. No rule for agent sessions' memory: what a new session reads to learn the project's state.
11. Uncommitted work in the archive repo (importer dedup fix, plans) that agents would not see.
12. Not decided: who reviews when the owner is away; whether Ripple policy allows agents with
    repo write access and an external API on this code.
