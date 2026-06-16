# perf-e2e — Margati end-to-end performance harness

A standalone Node CLI that sweeps **every margati-backend and margati-AI endpoint**
with real dummy accounts, runs the full assignment-sync pipeline for sample files,
times everything, prints a report, and posts the run to `POST /v1/perf/runs` so it
shows up on the `/admin/performance` dashboard.

No dependencies beyond **Node 18+** (global `fetch`). Zip extraction shells out to
`unzip`.

## Quick start

```bash
cp perf-e2e.config.example.json perf-e2e.config.json
# edit perf-e2e.config.json — fill in accounts, opsKey, assignmentsZip  (gitignored)

node run.mjs                       # full sweep, all accounts, parallel
node run.mjs --skip-pipeline       # endpoint + AI sweep only (fast)
node run.mjs --sequential          # one account at a time (clean baseline)
node run.mjs --parallel --concurrency 4   # concurrent-load probe
```

Exit code is `1` if any check failed → cron/CI friendly.

## Execution model

Each account runs the **entire** suite (auth → reads → writes → AI → pipeline →
post-pipeline reads). Health probes run once up front. Multi-account runs are either
**parallel** (default, realistic concurrent load) or **sequential**
(`--sequential`, non-contended timings). Every check is tagged with its account so the
dashboard attributes results per user.

## Phases (per account, in order)

| Phase | Hits |
| --- | --- |
| `health` (once) | backend `/health`, `/metrics`; AI `/`, `/health/redis` |
| `auth` | `POST /v1/auth/login` → `refresh-tokens` |
| `backend-read` | ~20 v1+v2 GETs (courses/overview/timeline, daily-plan, subscription, streaks, mastery, analysis, integrity, notifications…) |
| `backend-write` | feedback create→get→delete; lms-streak rest-mode |
| `ai-direct` | decode, concept-resource, feynman critique/depth, microtask-interaction, profile-questionnaire, weak-spot health, check-my-work |
| `pipeline` | per file: base64 → `POST /v1/assignments/sync` → poll to completion (stage timings + LLM cost) |
| `post-pipeline` | re-time aggregation reads **with real data**, workspace-doc, mwf, then cleanup-delete |

## Config

`perf-e2e.config.json` (copy from the example; **gitignored — holds secrets**):

| Key | Meaning |
| --- | --- |
| `backendUrl` / `aiUrl` | Targets |
| `opsKey` | `ASSIGNMENTS_SYNC_OPS_KEY` — required to post the run to the dashboard |
| `accounts` | Dummy `{email,password}` accounts; each runs the full suite |
| `assignmentsZip` | Zip (or dir) of sample files for the pipeline phase |
| `maxAssignments` | Cap on files through the pipeline (default 3) |
| `pipelineTimeoutMs` / `pollIntervalMs` | Poll budget (660s) / interval (5s) |
| `skipPipeline` / `skipAiHeavy` | Drop the slowest phases |
| `cleanup` | Delete created data afterwards (default true) |
| `label` / `env` | Tag the run for the dashboard |

### Env / flags

Precedence: **CLI flag → config file → env var → default**.

- Env: `PERF_ACCOUNTS_JSON`, `PERF_ACCOUNT_EMAIL`/`PERF_ACCOUNT_PASSWORD`,
  `PERF_BACKEND_URL`, `PERF_AI_URL`, `ASSIGNMENTS_SYNC_OPS_KEY`, `PERF_MODE`,
  `PERF_CONCURRENCY`.
- Flags: `--config`, `--backend`, `--ai`, `--ops-key`, `--zip`, `--label`, `--env`,
  `--max-assignments`, `--mode <parallel|sequential>`, `--concurrency N`,
  `--parallel`, `--sequential`, `--skip-pipeline`, `--skip-ai-heavy`.

## Clearing runs

```bash
MONGODB_URL=mongodb://… node clear-runs.mjs   # wipe the perfruns collection
```
(Or `DELETE /v1/perf/runs` over HTTP with the ops key, optional `?env=`.)

## Related

The platform-wide performance system (dashboard, per-service instrumentation) is
documented in the sibling `../perf-docs/` directory.
