#!/usr/bin/env node
/**
 * Margati E2E performance harness.
 *
 * Sweeps every margati-backend and margati-AI endpoint with real (dummy)
 * accounts, runs the full assignment-sync pipeline for every file in the
 * provided assignments zip/directory, times everything, prints a report and
 * posts the run to POST /v1/perf/runs so it shows up on /admin/performance.
 *
 * Each account runs the *entire* suite (auth → reads → writes → AI → pipeline).
 * With multiple accounts the suites run either:
 *   - parallel (default): all accounts at once, up to a concurrency cap — a
 *     realistic concurrent-load sweep; or
 *   - sequential: one account fully finishes before the next starts — clean,
 *     non-contended timings.
 * Health probes run once up front (account-independent). Every check is tagged
 * with its account so the dashboard can attribute results per user.
 *
 * Usage:
 *   node perf-e2e/run.mjs --config perf-e2e/perf-e2e.config.json
 *   node perf-e2e/run.mjs --sequential          # one account at a time
 *   node perf-e2e/run.mjs --parallel --concurrency 3
 *   node perf-e2e/run.mjs --skip-pipeline        # endpoint sweep only
 *   node perf-e2e/run.mjs --skip-ai-heavy        # skip slow LLM endpoints
 *
 * Requires Node 18+ (global fetch). Zip extraction shells out to `unzip`.
 */

import { execFileSync } from "node:child_process";
import { randomUUID } from "node:crypto";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import process from "node:process";

// --- CLI + config ---

const args = process.argv.slice(2);
const argValue = (flag) => {
  const i = args.indexOf(flag);
  return i >= 0 ? args[i + 1] : undefined;
};
const hasFlag = (flag) => args.includes(flag);

const configPath =
  argValue("--config") ?? path.join(path.dirname(new URL(import.meta.url).pathname), "perf-e2e.config.json");

let config = {};
if (fs.existsSync(configPath)) {
  config = JSON.parse(fs.readFileSync(configPath, "utf8"));
} else {
  console.warn(`! No config file at ${configPath} — relying on CLI flags / env vars`);
}

const BACKEND_URL = (argValue("--backend") ?? config.backendUrl ?? process.env.PERF_BACKEND_URL ?? "http://localhost:3000").replace(/\/$/, "");
const AI_URL = (argValue("--ai") ?? config.aiUrl ?? process.env.PERF_AI_URL ?? "http://localhost:8000").replace(/\/$/, "");
const OPS_KEY = argValue("--ops-key") ?? config.opsKey ?? process.env.ASSIGNMENTS_SYNC_OPS_KEY ?? "";
const ZIP_PATH = argValue("--zip") ?? config.assignmentsZip;
const LABEL = argValue("--label") ?? config.label ?? `perf-e2e ${new Date().toISOString().slice(0, 16)}`;
const ENV_NAME = argValue("--env") ?? config.env ?? "local";
const COURSE_NAME = config.courseName ?? "Perf E2E Course";
const MAX_ASSIGNMENTS = Number(argValue("--max-assignments") ?? config.maxAssignments ?? 3);
const PIPELINE_TIMEOUT_MS = Number(config.pipelineTimeoutMs ?? 660_000);
const POLL_INTERVAL_MS = Number(config.pollIntervalMs ?? 5_000);
const SKIP_PIPELINE = hasFlag("--skip-pipeline") || config.skipPipeline === true;
const SKIP_AI_HEAVY = hasFlag("--skip-ai-heavy") || config.skipAiHeavy === true;
const CLEANUP = config.cleanup !== false; // delete created assignments/goals by default

const accounts = config.accounts ?? [];
// UI-triggered runs pass accounts as JSON via env (never argv) — these take precedence.
if (process.env.PERF_ACCOUNTS_JSON) {
  try {
    const parsed = JSON.parse(process.env.PERF_ACCOUNTS_JSON);
    if (Array.isArray(parsed)) {
      accounts.length = 0;
      for (const a of parsed) {
        if (a?.email && a?.password) accounts.push({ email: a.email, password: a.password });
      }
    }
  } catch {
    console.error("✗ PERF_ACCOUNTS_JSON is not valid JSON.");
    process.exit(1);
  }
}
if (process.env.PERF_ACCOUNT_EMAIL && process.env.PERF_ACCOUNT_PASSWORD) {
  accounts.unshift({ email: process.env.PERF_ACCOUNT_EMAIL, password: process.env.PERF_ACCOUNT_PASSWORD });
}
if (accounts.length === 0) {
  console.error("✗ No dummy accounts configured. Add `accounts: [{email,password}]` to the config file.");
  process.exit(1);
}

// Execution mode: each account runs the full suite; "parallel" runs accounts
// concurrently (up to CONCURRENCY), "sequential" one at a time. Default parallel.
const RAW_MODE = (argValue("--mode") ?? process.env.PERF_MODE ?? config.mode ?? "parallel").toLowerCase();
const MODE = hasFlag("--sequential")
  ? "sequential"
  : hasFlag("--parallel")
    ? "parallel"
    : RAW_MODE === "sequential"
      ? "sequential"
      : "parallel";
const RAW_CONCURRENCY = Number(argValue("--concurrency") ?? process.env.PERF_CONCURRENCY ?? config.concurrency ?? 0);
// 0 / invalid → run all accounts at once; otherwise use the cap.
const CONCURRENCY = Number.isFinite(RAW_CONCURRENCY) && RAW_CONCURRENCY > 0 ? Math.floor(RAW_CONCURRENCY) : accounts.length;
const SHOW_TAG = accounts.length > 1; // prefix log lines with the account when multi-account

// --- check runner ---

const checks = []; // shared sink; every entry is tagged with its account (or null for health)

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

/**
 * Times one HTTP check. `accept` lists statuses counted as ok (default 2xx).
 * `account` tags the entry; `logTag` prefixes console output (multi-account runs).
 * Returns the parsed JSON body (or null) so dependent checks can chain.
 */
async function runCheck({ account, logTag, name, service, phase, method = "GET", url, headers = {}, body, rawBody, accept, timeoutMs = 120_000, meta, tolerate }) {
  const start = Date.now();
  const entry = { name, service, phase, method, endpoint: url.replace(BACKEND_URL, "").replace(AI_URL, ""), ok: false, durationMs: 0 };
  if (account) entry.account = account;
  if (meta) entry.meta = meta;
  let json = null;
  try {
    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), timeoutMs);
    // rawBody (e.g. FormData) is sent verbatim — fetch sets its own Content-Type
    // (with the multipart boundary), so we must not force application/json.
    const res = await fetch(url, {
      method,
      headers: rawBody !== undefined ? { ...headers } : { "Content-Type": "application/json", ...headers },
      body: rawBody !== undefined ? rawBody : body === undefined ? undefined : JSON.stringify(body),
      signal: controller.signal,
    });
    clearTimeout(timer);
    entry.status = res.status;
    entry.durationMs = Date.now() - start;
    try {
      json = await res.json();
    } catch {
      json = null;
    }
    const okStatuses = accept ?? null;
    entry.ok = okStatuses ? okStatuses.includes(res.status) : res.status >= 200 && res.status < 300;
    if (!entry.ok) {
      entry.error = (json && (json.message || json.detail || JSON.stringify(json).slice(0, 200))) || `HTTP ${res.status}`;
      // Known environmental limitation (e.g. message broker offline in dev) —
      // record as skipped with the cause instead of failing the whole sweep.
      if (tolerate && tolerate.test(entry.error)) {
        entry.skipped = true;
        entry.error = `tolerated (${entry.error})`;
      }
    }
  } catch (err) {
    entry.durationMs = Date.now() - start;
    entry.status = 0;
    entry.error = err?.name === "AbortError" ? `timeout after ${timeoutMs}ms` : String(err?.message ?? err);
  }
  checks.push(entry);
  const flag = entry.skipped ? "-" : entry.ok ? "✓" : "✗";
  const prefix = logTag ? `[${logTag}] ` : "";
  console.log(`  ${prefix}${flag} [${service}/${phase}] ${name} — ${entry.durationMs}ms${entry.error ? ` (${entry.error})` : ""}`);
  return { entry, json };
}

/** Records a skipped check so coverage gaps are visible on the dashboard. */
function recordSkip({ account, logTag, name, service, phase, reason }) {
  const entry = { name, service, phase, ok: true, skipped: true, durationMs: 0, error: reason };
  if (account) entry.account = account;
  checks.push(entry);
  const prefix = logTag ? `[${logTag}] ` : "";
  console.log(`  ${prefix}- [${service}/${phase}] ${name} — skipped (${reason})`);
}

/** Fresh per-account context (token + ids + assignments synced by that account). */
function makeCtx(account) {
  return {
    token: null,
    refreshToken: null,
    userId: null,
    accountEmail: account?.email ?? null,
    syncedAssignments: [], // { jobId, assignmentId, assignmentMongoId, title }
  };
}

/**
 * Binds a per-account "suite": its own context plus `check`/`skip`/`auth`
 * helpers that auto-tag with this account. Account-independent checks (health)
 * use {@link globalSuite} with a null account.
 */
function makeSuite(account) {
  const ctx = makeCtx(account);
  const logTag = SHOW_TAG && account ? account.email.split("@")[0].slice(0, 14) : null;
  return {
    ctx,
    account,
    check: (opts) => runCheck({ ...opts, account: account?.email ?? null, logTag }),
    skip: (name, service, phase, reason) => recordSkip({ account: account?.email ?? null, logTag, name, service, phase, reason }),
    auth: () => ({ Authorization: `Bearer ${ctx.token}` }),
  };
}

const globalSuite = makeSuite(null);
const opsHeaders = () => ({ "x-assignments-sync-ops-key": OPS_KEY });

// --- assignment file loading ---

/** Loads assignment files from a zip (via `unzip`) or a directory. Returns [] (and warns) if the source is missing/unreadable so the pipeline phase skips cleanly. */
function loadAssignmentFiles() {
  if (!ZIP_PATH) return [];
  if (!fs.existsSync(ZIP_PATH)) {
    console.warn(`  ! assignments path not found: ${ZIP_PATH} — pipeline phase will be skipped`);
    return [];
  }
  let dir = ZIP_PATH;
  if (ZIP_PATH.endsWith(".zip")) {
    dir = fs.mkdtempSync(path.join(os.tmpdir(), "perf-e2e-assignments-"));
    try {
      execFileSync("unzip", ["-o", "-q", ZIP_PATH, "-d", dir]);
    } catch (err) {
      console.warn(`  ! could not unzip ${ZIP_PATH}: ${err?.stderr?.toString().trim() || err.message} — pipeline phase will be skipped`);
      return [];
    }
  }
  const exts = new Set([".pdf", ".docx", ".doc", ".txt", ".md", ".png", ".jpg", ".jpeg"]);
  const files = [];
  const walk = (d) => {
    for (const name of fs.readdirSync(d)) {
      const full = path.join(d, name);
      const stat = fs.statSync(full);
      if (stat.isDirectory()) walk(full);
      else if (exts.has(path.extname(name).toLowerCase()) && !name.startsWith(".")) files.push(full);
    }
  };
  walk(dir);
  return files.slice(0, MAX_ASSIGNMENTS);
}

const mimeFor = (file) => {
  const ext = path.extname(file).toLowerCase();
  return {
    ".pdf": "application/pdf",
    ".docx": "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
    ".doc": "application/msword",
    ".txt": "text/plain",
    ".md": "text/markdown",
    ".png": "image/png",
    ".jpg": "image/jpeg",
    ".jpeg": "image/jpeg",
  }[ext] ?? "application/octet-stream";
};

// --- phases (each takes a suite `s`; health uses the global suite) ---

async function phaseHealth(s) {
  console.log("\n== Phase: health ==");
  await s.check({ name: "backend /health", service: "backend", phase: "health", url: `${BACKEND_URL}/health` });
  await s.check({ name: "backend /metrics", service: "backend", phase: "health", url: `${BACKEND_URL}/metrics` });
  await s.check({ name: "AI / (root health)", service: "ai", phase: "health", url: `${AI_URL}/` });
  await s.check({ name: "AI /health/redis", service: "ai", phase: "health", url: `${AI_URL}/health/redis` });
}

async function phaseAuth(s) {
  const account = s.account;
  const { entry, json } = await s.check({
    name: `login ${account.email}`,
    service: "backend",
    phase: "auth",
    method: "POST",
    url: `${BACKEND_URL}/v1/auth/login`,
    body: { email: account.email, password: account.password },
  });
  if (!entry.ok || !json?.tokens?.access?.token) {
    console.error(`✗ Login failed for ${account.email} — skipping its authenticated checks.`);
    return false;
  }
  s.ctx.token = json.tokens.access.token;
  s.ctx.refreshToken = json.tokens.refresh?.token ?? null;
  s.ctx.userId = json.user?.id ?? json.user?._id ?? null;

  if (s.ctx.refreshToken) {
    const { json: refreshed } = await s.check({
      name: "refresh tokens",
      service: "backend",
      phase: "auth",
      method: "POST",
      url: `${BACKEND_URL}/v1/auth/refresh-tokens`,
      body: { refreshToken: s.ctx.refreshToken },
    });
    if (refreshed?.tokens?.access?.token) {
      s.ctx.token = refreshed.tokens.access.token;
      s.ctx.refreshToken = refreshed.tokens.refresh?.token ?? s.ctx.refreshToken;
    }
  }
  return true;
}

async function phaseBackendRead(s) {
  // mastery/analysis endpoints scope by the user's LMS externalId; the backend
  // resolves a Mongo _id via findById fallback, so ctx.userId works here.
  const extId = encodeURIComponent(s.ctx.userId ?? "");
  const gets = [
    ["assignments courses", "/v1/assignments/courses"],
    ["assignments courses overview", "/v1/assignments/courses/overview"],
    ["assignments timeline view", "/v1/assignments/courses/timeline-view"],
    ["daily plan", "/v1/assignments/daily-plan"],
    ["subscription info", "/v1/subscription/info"],
    ["subscription balance", "/v1/subscription/balance"],
    ["user friends", "/v1/users/friends"],
    ["invitation stats", "/v1/users/invitations/stats"],
    ["invitation history", "/v1/users/invitations/history"],
    ["success-profile analytics", "/v1/users/success-profile/analytics"],
    ["lms-streak", "/v1/lms-streak"],
    ["lms-streak rest-mode", "/v1/lms-streak/rest-mode"],
    ["lms-streak repair-quest", "/v1/lms-streak/repair-quest"],
    ["lms-streak heatmap", "/v1/lms-streak/heatmap?range=30d"],
    ["feedback list", "/v1/feedback"],
    ["mastery list", `/v2/mastery?externalId=${extId}`],
    ["mastery today", `/v2/mastery/today?externalId=${extId}`],
    ["analysis telemetry", `/v2/analysis/telemetry?externalId=${extId}&assignmentId=perf-e2e-none`, [200, 400]],
    ["analysis pending-reviews", "/v2/analysis/pending-reviews", [200, 400]],
    ["integrity reports", "/v2/integrity/reports", [200, 400]],
  ];
  for (const [name, endpoint, accept] of gets) {
    await s.check({
      name: `GET ${endpoint}`,
      service: "backend",
      phase: "backend-read",
      url: `${BACKEND_URL}${endpoint}`,
      headers: s.auth(),
      accept,
      meta: { label: name },
    });
  }
  if (s.ctx.userId) {
    await s.check({
      name: "notifications list",
      service: "backend",
      phase: "backend-read",
      url: `${BACKEND_URL}/v1/notifications/${s.ctx.userId}`,
      headers: s.auth(),
    });
    await s.check({
      name: "notifications unread-count",
      service: "backend",
      phase: "backend-read",
      url: `${BACKEND_URL}/v1/notifications/${s.ctx.userId}/unread-count`,
      headers: s.auth(),
    });
  } else {
    s.skip("notifications", "backend", "backend-read", "no userId from login response");
  }
}

async function phaseBackendWrite(s) {
  // Allowlisted writes only (goal module is excluded). Heavier write coverage is
  // also exercised by the assignment-sync pipeline + post-pipeline delete calls.

  // feedback: create → get → delete (self-cleaning).
  const { json: created } = await s.check({
    name: "create feedback",
    service: "backend",
    phase: "backend-write",
    method: "POST",
    url: `${BACKEND_URL}/v1/feedback`,
    headers: s.auth(),
    body: {
      type: "response",
      feel: "neutral",
      chunk: "Perf E2E feedback chunk",
      guidance: "Created by the perf-e2e harness",
      score: 5,
      notes: "throwaway",
    },
  });
  const feedbackId = created?.id ?? created?._id ?? created?.feedback?.id ?? created?.feedback?._id ?? created?.data?.id;
  if (feedbackId) {
    await s.check({
      name: "get created feedback",
      service: "backend",
      phase: "backend-write",
      url: `${BACKEND_URL}/v1/feedback/${feedbackId}`,
      headers: s.auth(),
    });
    if (CLEANUP) {
      await s.check({
        name: "delete created feedback",
        service: "backend",
        phase: "backend-write",
        method: "DELETE",
        url: `${BACKEND_URL}/v1/feedback/${feedbackId}`,
        headers: s.auth(),
        accept: [200, 204],
      });
    }
  } else {
    s.skip("feedback get/delete", "backend", "backend-write", "feedback create did not return an id");
  }

  // lms-streak: update rest mode (all fields optional, low-impact, reversible).
  await s.check({
    name: "lms-streak update rest-mode",
    service: "backend",
    phase: "backend-write",
    method: "POST",
    url: `${BACKEND_URL}/v1/lms-streak/rest-mode`,
    headers: s.auth(),
    body: { enabled: false },
  });
}

async function phaseAiDirect(s) {
  if (SKIP_AI_HEAVY) {
    s.skip("AI LLM endpoints", "ai", "ai-direct", "--skip-ai-heavy");
    return;
  }
  const sampleText =
    "Write a 500-word essay comparing photosynthesis and cellular respiration. " +
    "Cover the inputs and outputs of each process and where each occurs in the cell.";

  await s.check({
    name: "assignment-decode",
    service: "ai",
    phase: "ai-direct",
    method: "POST",
    url: `${AI_URL}/assignment-decode`,
    headers: s.auth(),
    body: { assignment_name: "Perf E2E decode", assignment_text: sampleText },
    timeoutMs: 180_000,
  });

  await s.check({
    name: "assignment-concept-resource",
    service: "ai",
    phase: "ai-direct",
    method: "POST",
    url: `${AI_URL}/assignment-concept-resource`,
    headers: s.auth(),
    body: {
      assignment_text: sampleText,
      concept_name: "Photosynthesis",
      location_and_use: "Core process the essay must explain",
    },
    timeoutMs: 240_000,
  });

  await s.check({
    name: "feynman-critique",
    service: "ai",
    phase: "ai-direct",
    method: "POST",
    url: `${AI_URL}/feynman-critique`,
    headers: s.auth(),
    body: {
      title: "Explain photosynthesis",
      description: "Explain photosynthesis in your own words.",
      feynmanQuestion: "How does a plant turn sunlight into usable energy?",
      feynmanAnswer:
        "Plants capture light in chloroplasts and use it to combine carbon dioxide and water into glucose, releasing oxygen.",
    },
    timeoutMs: 180_000,
  });

  await s.check({
    name: "feynman-depth",
    service: "ai",
    phase: "ai-direct",
    method: "POST",
    url: `${AI_URL}/feynman-depth`,
    headers: s.auth(),
    body: {
      assignmentTitle: "Perf E2E assignment",
      responses: [
        {
          microtaskId: "perf-e2e-mt-1",
          microtaskConcept: "Photosynthesis",
          responseText:
            "Photosynthesis converts light energy into chemical energy stored as glucose; it happens in the chloroplast.",
          timeToWriteMs: 45_000,
          wordCount: 18,
        },
      ],
    },
    timeoutMs: 180_000,
  });

  await s.check({
    name: "microtask-interaction-analysis",
    service: "ai",
    phase: "ai-direct",
    method: "POST",
    url: `${AI_URL}/microtask-interaction-analysis`,
    headers: s.auth(),
    body: {
      microtasks: [
        {
          microtaskId: "perf-e2e-mt-1",
          title: "Explain photosynthesis",
          description: "Explain in your own words",
        },
      ],
    },
    accept: [200, 400, 422],
    timeoutMs: 180_000,
  });

  await s.check({
    name: "profile-questionnaire",
    service: "ai",
    phase: "ai-direct",
    method: "POST",
    url: `${AI_URL}/profile-questionnaire`,
    headers: s.auth(),
    body: {
      answers: [{ question: "How do you prefer to learn?", answer: "Short visual explanations" }],
    },
    accept: [200, 400, 422],
    timeoutMs: 180_000,
  });

  await s.check({
    name: "weak-spot-analysis health",
    service: "ai",
    phase: "ai-direct",
    url: `${AI_URL}/weak-spot-analysis/health`,
    headers: s.auth(),
    accept: [200, 404],
  });

  // check-my-work-v2: multipart grading endpoint (backend → AI). A full grade
  // needs a synced assignment + microtask owned by the account; with a throwaway
  // id it short-circuits at resolveIds (404) before the AI call, so we accept the
  // early-validation statuses — this still measures auth, multer parse and routing.
  const cmwForm = new FormData();
  cmwForm.append("assignment_id", "perf-e2e-none");
  cmwForm.append("mode", "partial");
  cmwForm.append("current_microtask_id", "perf-e2e-none");
  cmwForm.append("files", new Blob(["perf-e2e check-my-work probe"], { type: "text/plain" }), "perf-e2e.txt");
  await s.check({
    name: "check-my-work (v2)",
    service: "backend",
    phase: "ai-direct",
    method: "POST",
    url: `${BACKEND_URL}/v2/check-my-work`,
    headers: s.auth(),
    rawBody: cmwForm,
    accept: [200, 400, 404, 422],
    timeoutMs: 180_000,
  });
}

/** Runs one file through the full sync pipeline and polls to completion. */
async function runPipelineForFile(s, file) {
  const filename = path.basename(file);
  const data = fs.readFileSync(file).toString("base64");
  const title = `Perf E2E — ${filename}`;

  const { entry: syncEntry, json: syncJson } = await s.check({
    name: `sync ${filename}`,
    service: "pipeline",
    phase: "pipeline",
    method: "POST",
    url: `${BACKEND_URL}/v1/assignments/sync`,
    headers: s.auth(),
    body: {
      courseName: COURSE_NAME,
      assignment: {
        title,
        description: "Uploaded by perf-e2e harness",
        files: [{ data, mimeType: mimeFor(file), filename }],
      },
    },
    timeoutMs: 60_000,
  });
  const jobId = syncJson?.data?.jobId ?? syncJson?.jobId;
  if (!syncEntry.ok || !jobId) {
    s.skip(`pipeline poll ${filename}`, "pipeline", "pipeline", "sync did not return a jobId");
    return;
  }

  // Poll until completed/failed; the poll itself is one timed check.
  const pollStart = Date.now();
  let finalStatus = "timeout";
  let lastJson = null;
  while (Date.now() - pollStart < PIPELINE_TIMEOUT_MS) {
    await sleep(POLL_INTERVAL_MS);
    try {
      const res = await fetch(`${BACKEND_URL}/v1/assignments/sync/status/${jobId}`, { headers: s.auth() });
      lastJson = await res.json().catch(() => null);
      const status = lastJson?.data?.status ?? lastJson?.status;
      if (status === "completed" || status === "failed") {
        finalStatus = status;
        break;
      }
    } catch {
      /* transient poll errors are fine */
    }
  }
  const job = lastJson?.data ?? lastJson ?? {};
  checks.push({
    name: `pipeline ${filename}`,
    service: "pipeline",
    phase: "pipeline",
    method: "POST",
    endpoint: "/v1/assignments/sync → status poll",
    account: s.account?.email ?? null,
    ok: finalStatus === "completed",
    durationMs: Date.now() - pollStart,
    error: finalStatus === "completed" ? undefined : `final status: ${finalStatus}${job.error ? ` — ${job.error}` : ""}`,
    meta: {
      jobId,
      pipeline_version: job.pipeline_version,
      pipeline_timings: job.pipeline_timings,
      llm_cost_usd: job.llmCostUsd ?? job.llm_cost,
      microtaskCount: job.microtaskCount,
      progressPercent: job.progressPercent,
    },
  });
  const prefix = SHOW_TAG && s.account ? `[${s.account.email.split("@")[0].slice(0, 14)}] ` : "";
  console.log(`  ${prefix}${finalStatus === "completed" ? "✓" : "✗"} [pipeline] ${filename} — ${finalStatus} in ${Math.round((Date.now() - pollStart) / 1000)}s`);

  if (finalStatus === "completed") {
    s.ctx.syncedAssignments.push({
      jobId,
      title,
      assignmentId: job.assignmentId,
      assignmentMongoId: job.assignmentMongoId,
    });
  }
}

async function phasePipeline(s) {
  if (SKIP_PIPELINE) {
    s.skip("assignment pipeline", "pipeline", "pipeline", "--skip-pipeline");
    return;
  }
  const files = loadAssignmentFiles();
  if (files.length === 0) {
    s.skip("assignment pipeline", "pipeline", "pipeline", "no assignments zip/dir provided (--zip)");
    return;
  }
  for (const file of files) {
    await runPipelineForFile(s, file);
  }
}

async function phasePostPipelineReads(s) {
  const synced = s.ctx.syncedAssignments[0];
  if (!synced) {
    s.skip("post-pipeline reads", "backend", "post-pipeline", "no completed pipeline assignment");
    return;
  }
  // Re-time the heavy aggregation endpoints now that real data exists.
  for (const endpoint of [
    "/v1/assignments/daily-plan",
    "/v1/assignments/courses/overview",
    "/v1/assignments/courses/timeline-view",
  ]) {
    await s.check({
      name: `GET ${endpoint} (with data)`,
      service: "backend",
      phase: "post-pipeline",
      url: `${BACKEND_URL}${endpoint}`,
      headers: s.auth(),
    });
  }
  const assignmentRef = synced.assignmentMongoId ?? synced.assignmentId;
  if (assignmentRef) {
    await s.check({
      name: "workspace-doc for synced assignment",
      service: "backend",
      phase: "post-pipeline",
      url: `${BACKEND_URL}/v2/workspace-doc/${assignmentRef}`,
      headers: s.auth(),
      accept: [200, 404],
    });
    await s.check({
      name: "mwf for synced assignment",
      service: "backend",
      phase: "post-pipeline",
      url: `${BACKEND_URL}/v2/mwf/${assignmentRef}`,
      headers: s.auth(),
      accept: [200, 404],
    });
  }
  if (CLEANUP) {
    for (const a of s.ctx.syncedAssignments) {
      const ref = a.assignmentMongoId ?? a.assignmentId;
      if (!ref) continue;
      await s.check({
        name: `delete synced assignment ${a.title}`,
        service: "backend",
        phase: "post-pipeline",
        method: "DELETE",
        url: `${BACKEND_URL}/v1/assignments/${ref}`,
        headers: s.auth(),
        accept: [200, 204, 404],
      });
    }
  }
}

/** Runs the full authenticated suite for one account (phases stay ordered). */
async function runAccountSuite(account) {
  const s = makeSuite(account);
  console.log(`\n######## Account: ${account.email} ########`);
  const authed = await phaseAuth(s);
  if (!authed) return;
  await phaseBackendRead(s);
  await phaseBackendWrite(s);
  await phaseAiDirect(s);
  await phasePipeline(s);
  await phasePostPipelineReads(s);
}

/** Runs `worker` over `items` with at most `limit` in flight at once. */
async function runPool(items, limit, worker) {
  const queue = [...items];
  const runners = Array.from({ length: Math.max(1, Math.min(limit, items.length)) }, async () => {
    while (queue.length > 0) {
      const item = queue.shift();
      await worker(item);
    }
  });
  await Promise.all(runners);
}

// --- report + upload ---

function printSummary(run) {
  const { summary } = run;
  console.log("\n================ PERF E2E SUMMARY ================");
  console.log(`Run:      ${run.runId} (${run.label})`);
  console.log(`Mode:     ${MODE}${MODE === "parallel" && accounts.length > 1 ? ` (concurrency ${Math.min(CONCURRENCY, accounts.length)})` : ""} · ${accounts.length} account(s)`);
  console.log(`Checks:   ${summary.passed}/${summary.total} passed, ${summary.failed} failed, ${summary.skipped} skipped`);
  console.log(`Total:    ${Math.round(run.totalDurationMs / 1000)}s`);
  if (summary.slowestName) console.log(`Slowest:  ${summary.slowestName} (${Math.round(summary.slowestMs)}ms)`);

  // Per-account pass/fail tally (multi-account runs).
  if (accounts.length > 1) {
    console.log("\nPer-account:");
    for (const a of accounts) {
      const mine = checks.filter((c) => c.account === a.email);
      const p = mine.filter((c) => c.ok && !c.skipped).length;
      const f = mine.filter((c) => !c.ok && !c.skipped).length;
      const sk = mine.filter((c) => c.skipped).length;
      console.log(`  ${a.email.padEnd(32)} ${p}/${mine.length} passed, ${f} failed, ${sk} skipped`);
    }
  }

  const slow = checks
    .filter((c) => !c.skipped)
    .sort((a, b) => b.durationMs - a.durationMs)
    .slice(0, 10);
  console.log("\nTop 10 slowest checks:");
  for (const c of slow) {
    console.log(`  ${String(Math.round(c.durationMs)).padStart(8)}ms  ${c.ok ? " " : "✗"} ${c.account ? `[${c.account.split("@")[0]}] ` : ""}${c.name}`);
  }
  const failed = checks.filter((c) => !c.ok && !c.skipped);
  if (failed.length > 0) {
    console.log("\nFailed checks:");
    for (const c of failed) console.log(`  ✗ ${c.account ? `[${c.account.split("@")[0]}] ` : ""}${c.name}: ${c.error}`);
  }
}

async function postRun(run) {
  if (!OPS_KEY) {
    console.warn("\n! ASSIGNMENTS_SYNC_OPS_KEY not set — run NOT posted to the dashboard.");
    return;
  }
  try {
    const res = await fetch(`${BACKEND_URL}/v1/perf/runs`, {
      method: "POST",
      headers: { "Content-Type": "application/json", ...opsHeaders() },
      body: JSON.stringify(run),
    });
    if (res.ok) {
      console.log(`\n✓ Run posted — view at /admin/performance?key=${OPS_KEY.slice(0, 4)}…`);
    } else {
      console.warn(`\n! Failed to post run: HTTP ${res.status} ${await res.text()}`);
    }
  } catch (err) {
    console.warn(`\n! Failed to post run: ${err}`);
  }
}

// --- main ---

const startedAt = new Date();
const parallel = MODE === "parallel" && accounts.length > 1;
const effectiveConcurrency = parallel ? Math.min(CONCURRENCY, accounts.length) : 1;
console.log(
  `Margati perf-e2e — backend=${BACKEND_URL} ai=${AI_URL} label="${LABEL}" mode=${MODE}` +
    `${parallel ? ` concurrency=${effectiveConcurrency}` : ""} accounts=${accounts.length}`,
);

await phaseHealth(globalSuite);
if (parallel) {
  await runPool(accounts, effectiveConcurrency, runAccountSuite);
} else {
  for (const account of accounts) {
    await runAccountSuite(account);
  }
}

const finishedAt = new Date();
const passed = checks.filter((c) => c.ok && !c.skipped).length;
const skipped = checks.filter((c) => c.skipped).length;
const failed = checks.filter((c) => !c.ok && !c.skipped).length;
const slowest = checks.filter((c) => !c.skipped).sort((a, b) => b.durationMs - a.durationMs)[0];

const run = {
  runId: `run-${startedAt.toISOString().replace(/[:.]/g, "-")}-${randomUUID().slice(0, 8)}`,
  label: LABEL,
  env: ENV_NAME,
  startedAt: startedAt.toISOString(),
  finishedAt: finishedAt.toISOString(),
  totalDurationMs: finishedAt - startedAt,
  accountEmail: accounts.length === 1 ? accounts[0].email : `${accounts.length} accounts · ${MODE}`,
  checks,
  summary: {
    total: checks.length,
    passed,
    failed,
    skipped,
    slowestName: slowest?.name,
    slowestMs: slowest?.durationMs,
  },
};

printSummary(run);
await postRun(run);
process.exit(failed > 0 ? 1 : 0);
