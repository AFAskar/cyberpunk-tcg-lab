import { spawn } from "node:child_process";
import { randomBytes } from "node:crypto";
import { readFileSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";
import {
  OPTIMIZER_VERSION,
  hashJsonData,
  normalizePositiveInt,
} from "../src/freshness.mjs";
import {
  DEFAULT_FLEET_WORKER_PATH,
  DISTRIBUTED_PROTOCOL_VERSION,
  buildCompatibilityStamp,
  computeSimEngineHash,
  detectEffectiveCpuLimit,
  formatErrorDetail,
  isRetryableNetworkError,
  resolveAuthToken,
  resolveWorkerConcurrencyAndThreads,
  validateCoordinatorUrl,
} from "./distributed-protocol.mjs";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const APP_ROOT = path.resolve(__dirname, "..");
const DEFAULT_CARDS_PATH = path.join(APP_ROOT, "data/cards.json");
const DEFAULT_OPPONENTS_PATH = path.join(__dirname, "opponents-11.json");
const WORKER_MAX_BUFFER = 32 * 1024 * 1024;
const RESULT_SUBMIT_ATTEMPTS = 4;

function sleep(ms, signal) {
  if (ms <= 0) return Promise.resolve();
  return new Promise((resolve) => {
    if (signal?.aborted) {
      resolve();
      return;
    }
    const timer = setTimeout(() => {
      cleanup();
      resolve();
    }, ms);
    const onAbort = () => {
      clearTimeout(timer);
      cleanup();
      resolve();
    };
    const cleanup = () => {
      signal?.removeEventListener("abort", onAbort);
    };
    signal?.addEventListener("abort", onAbort, { once: true });
  });
}

export function createWarmFleetWorker({
  threads,
  fleetWorkerPath = DEFAULT_FLEET_WORKER_PATH,
} = {}) {
  let child = null;
  let stdoutBuf = "";
  let pending = null;

  const terminateChild = (target) => {
    if (!target || target.exitCode !== null || target.killed) return;
    target.kill("SIGTERM");
    const killTimer = setTimeout(() => {
      if (target.exitCode === null) {
        try {
          target.kill("SIGKILL");
        } catch {
          // Ignore already-exited process.
        }
      }
    }, 2000);
    killTimer.unref?.();
  };

  const resetChild = (err) => {
    const target = child;
    child = null;
    stdoutBuf = "";
    if (pending) {
      const p = pending;
      pending = null;
      p.cleanup();
      p.reject(err);
    }
    terminateChild(target);
  };

  const ensureChild = () => {
    if (child && child.exitCode === null && !child.killed) return child;
    const proc = spawn(process.execPath, [fleetWorkerPath, "--stream", String(threads)], {
      stdio: ["pipe", "pipe", "inherit"],
    });
    child = proc;
    stdoutBuf = "";

    proc.stdout.setEncoding("utf8");
    proc.stdout.on("data", (chunk) => {
      if (proc !== child) return;
      stdoutBuf += chunk;
      if (stdoutBuf.length > WORKER_MAX_BUFFER) {
        resetChild(new Error(`Fleet worker stdout exceeded ${WORKER_MAX_BUFFER} bytes`));
        return;
      }
      const nl = stdoutBuf.indexOf("\n");
      if (nl !== -1 && pending) {
        const line = stdoutBuf.slice(0, nl).trim();
        stdoutBuf = stdoutBuf.slice(nl + 1);
        let parsed;
        try {
          parsed = JSON.parse(line);
        } catch (err) {
          resetChild(err);
          return;
        }
        const p = pending;
        pending = null;
        p.cleanup();
        p.resolve(parsed);
      }
    });

    proc.stdout.on("error", (err) => {
      if (proc === child) resetChild(err);
    });
    proc.stdin.on("error", (err) => {
      if (proc === child && err.code !== "EPIPE" && err.code !== "ERR_STREAM_DESTROYED") {
        resetChild(err);
      }
    });
    proc.on("error", (err) => {
      if (proc === child) resetChild(err);
    });
    proc.on("close", (code, exitSignal) => {
      if (proc !== child) return;
      child = null;
      stdoutBuf = "";
      if (pending) {
        const p = pending;
        pending = null;
        p.cleanup();
        p.reject(
          new Error(
            exitSignal
              ? `Fleet worker terminated by signal ${exitSignal}`
              : `Fleet worker exited with code ${code}`,
          ),
        );
      }
    });

    return proc;
  };

  return {
    run(payload, { signal } = {}) {
      return new Promise((resolve, reject) => {
        if (signal?.aborted) {
          const err = new Error("Task execution aborted");
          err.name = "AbortError";
          reject(err);
          return;
        }
        const proc = ensureChild();
        const onAbort = () => {
          const err = new Error("Task execution cancelled");
          err.name = "AbortError";
          resetChild(err);
        };
        const cleanup = () => {
          signal?.removeEventListener("abort", onAbort);
        };
        signal?.addEventListener("abort", onAbort, { once: true });
        pending = { resolve, reject, cleanup };
        proc.stdin.write(JSON.stringify({ ...payload, threads }) + "\n");
      });
    },
    close() {
      const target = child;
      child = null;
      stdoutBuf = "";
      if (pending) {
        const p = pending;
        pending = null;
        p.cleanup();
        const err = new Error("Worker pool closed");
        err.name = "AbortError";
        p.reject(err);
      }
      if (target && target.exitCode === null && !target.killed) {
        try {
          target.stdin.end();
        } catch {
          // Ignore closed stdin.
        }
        terminateChild(target);
      }
    },
  };
}

function buildDefaultCompatibility(options = {}) {
  const cards = options.cards
    ? options.cards
    : JSON.parse(readFileSync(DEFAULT_CARDS_PATH, "utf8"));
  const opponents = options.opponents
    ? options.opponents
    : JSON.parse(readFileSync(DEFAULT_OPPONENTS_PATH, "utf8"));
  return buildCompatibilityStamp({
    protocolVersion: options.protocolVersion ?? DISTRIBUTED_PROTOCOL_VERSION,
    optimizerVersion: options.optimizerVersion ?? OPTIMIZER_VERSION,
    simEngineHash: options.simEngineHash ?? computeSimEngineHash(options.fleetWorkerPath),
    cardsHash: options.cardsHash ?? hashJsonData(cards),
    opponentsHash: options.opponentsHash ?? hashJsonData(opponents),
  });
}

export async function runWorkerAgent(options = {}) {
  const allowInsecureHttp = Boolean(
    options.allowInsecureHttp ?? process.env.WORKER_ALLOW_INSECURE_HTTP === "1",
  );
  const coordinatorUrl = validateCoordinatorUrl(
    options.coordinatorUrl ?? process.env.COORDINATOR_URL ?? "",
    { allowInsecureHttp },
  );

  const authToken = resolveAuthToken({
    token: options.authToken,
    tokenFile: options.authTokenFile,
  });
  const cpuLimit = options.cpuLimit ?? detectEffectiveCpuLimit();
  const { concurrency, threads } = resolveWorkerConcurrencyAndThreads({
    requestedThreads: options.threads ?? process.env.WORKER_THREADS ?? process.env.SIM_THREADS,
    requestedConcurrency: options.concurrency ?? process.env.WORKER_CONCURRENCY ?? 1,
    cpuLimit,
  });
  const pollIntervalMs = normalizePositiveInt(
    options.pollIntervalMs ?? process.env.WORKER_POLL_MS,
    2000,
  );
  const maxPollIntervalMs = Math.max(
    pollIntervalMs,
    normalizePositiveInt(options.maxPollIntervalMs ?? process.env.WORKER_MAX_POLL_MS, 15000),
  );
  const requestTimeoutMs = normalizePositiveInt(
    options.requestTimeoutMs ?? process.env.WORKER_REQUEST_TIMEOUT_MS,
    15000,
  );
  const configuredTaskTimeoutMs =
    options.taskTimeoutMs !== undefined
      ? normalizePositiveInt(options.taskTimeoutMs, null)
      : process.env.WORKER_TASK_TIMEOUT_MS !== undefined
        ? normalizePositiveInt(process.env.WORKER_TASK_TIMEOUT_MS, null)
        : null;
  const redact = (err) => formatErrorDetail(err, { redactToken: authToken });
  const runOnce = Boolean(options.runOnce ?? process.env.WORKER_RUN_ONCE === "1");
  const failFast = Boolean(options.failFast ?? process.env.WORKER_FAIL_FAST === "1");
  const workerId = String(
    options.workerId ??
      process.env.WORKER_ID ??
      `${os.hostname()}-${process.pid}-${randomBytes(3).toString("hex")}`,
  );
  const logger = options.logger || console;
  const fetchImpl = options.fetchImpl || globalThis.fetch;
  const fleetWorkerPath = options.fleetWorkerPath || DEFAULT_FLEET_WORKER_PATH;
  const customExecuteTask = options.executeTask || null;
  const compatibility = options.compatibility || buildDefaultCompatibility(options);
  const outerSignal = options.signal;
  const internalAbort = new AbortController();
  const runSignal = internalAbort.signal;
  const onOuterAbortSignal = () => internalAbort.abort();
  if (outerSignal?.aborted) {
    internalAbort.abort();
  } else {
    outerSignal?.addEventListener("abort", onOuterAbortSignal, { once: true });
  }

  const rawNice = options.nice ?? process.env.WORKER_NICE;
  if (rawNice !== undefined && rawNice !== null && String(rawNice).trim() !== "") {
    const nice = Math.trunc(Number(rawNice));
    if (Number.isFinite(nice) && nice >= -20 && nice <= 19) {
      try {
        os.setPriority(0, nice);
      } catch (err) {
        logger.log(`[worker-agent] Could not apply WORKER_NICE=${nice}: ${redact(err)}`);
      }
    }
  }

  const workerInfo = {
    hostname: os.hostname(),
    arch: process.arch,
    platform: process.platform,
    cpus: os.cpus().length,
    cpuLimit,
    threads,
    concurrency,
  };

  logger.log(
    `[worker-agent] Starting worker ${workerId} -> ${coordinatorUrl} (arch=${workerInfo.arch}, threads=${threads}/${cpuLimit}, concurrency=${concurrency})`,
  );

  async function postJson(pathname, body, { timeoutMs = requestTimeoutMs, abortSignal } = {}) {
    const headers = {
      "Content-Type": "application/json",
      Connection: "close",
    };
    if (authToken) headers.Authorization = `Bearer ${authToken}`;

    const timeoutSignal = AbortSignal.timeout(timeoutMs);
    const combinedSignal = abortSignal
      ? AbortSignal.any([abortSignal, timeoutSignal])
      : timeoutSignal;

    const res = await fetchImpl(`${coordinatorUrl}${pathname}`, {
      method: "POST",
      headers,
      body: JSON.stringify(body),
      signal: combinedSignal,
    });
    const text = await res.text();
    let data = null;
    if (text) {
      try {
        data = JSON.parse(text);
      } catch {
        data = { raw: text };
      }
    }
    return { status: res.status, ok: res.ok, data };
  }

  async function submitResultWithRetry(payload) {
    let lastError = null;
    for (let attempt = 1; attempt <= RESULT_SUBMIT_ATTEMPTS; attempt++) {
      if (runSignal.aborted) {
        const err = new Error("Worker shutting down");
        err.name = "AbortError";
        throw err;
      }
      try {
        const res = await postJson("/api/distributed/result", payload, {
          abortSignal: runSignal,
        });
        if (res.ok || (res.status >= 400 && res.status < 500)) {
          return res;
        }
        lastError = new Error(`HTTP ${res.status}`);
      } catch (err) {
        lastError = err;
        if (runSignal.aborted || !isRetryableNetworkError(err) || attempt === RESULT_SUBMIT_ATTEMPTS) {
          throw err;
        }
      }
      await sleep(250 * attempt, runSignal);
    }
    throw lastError || new Error("Failed to submit result");
  }

  async function reportFailureBestEffort(task, error, retryable = true) {
    try {
      await postJson(
        "/api/distributed/fail",
        {
          workerId,
          runId: task.runId,
          stageId: task.stageId,
          taskId: task.taskId,
          leaseId: task.leaseId,
          compatibility,
          retryable,
          error: redact(error),
        },
        { timeoutMs: Math.min(5000, requestTimeoutMs) },
      );
    } catch {
      // Best-effort release; lease TTL covers unreachable coordinator.
    }
  }

  const stats = {
    workerId,
    tasksCompleted: 0,
    gamesCompleted: 0,
    tasksCancelled: 0,
    tasksFailed: 0,
    versionMismatches: 0,
    authErrors: 0,
  };

  const runOnceDisconnectLimit = normalizePositiveInt(
    options.runOnceDisconnectLimit ?? process.env.WORKER_RUN_ONCE_DISCONNECT_LIMIT,
    3,
  );
  let hasSeenWork = false;
  let fatalError = null;

  async function runSlot(slotIdx) {
    let idleBackoffMs = pollIntervalMs;
    let consecutiveDisconnectsAfterWork = 0;
    const warmWorker = customExecuteTask
      ? null
      : createWarmFleetWorker({ threads, fleetWorkerPath });

    try {
    while (!runSignal.aborted) {
      let claimRes;
      try {
        claimRes = await postJson(
          "/api/distributed/claim",
          { workerId, workerInfo, compatibility },
          { abortSignal: runSignal },
        );
      } catch (err) {
        if (runSignal.aborted) break;
        if (runOnce && hasSeenWork) {
          consecutiveDisconnectsAfterWork++;
          if (consecutiveDisconnectsAfterWork >= runOnceDisconnectLimit) {
            logger.log(
              `[worker-agent] Coordinator closed after run activity (${consecutiveDisconnectsAfterWork} consecutive disconnect(s)); exiting run-once worker.`,
            );
            break;
          }
        }
        logger.log(
          `[worker-agent] Slot ${slotIdx} claim failed (${redact(err)}); retrying in ${idleBackoffMs}ms...`,
        );
        await sleep(idleBackoffMs, runSignal);
        idleBackoffMs = Math.min(maxPollIntervalMs, Math.floor(idleBackoffMs * 1.5));
        continue;
      }

      if (claimRes.status === 401) {
        stats.authErrors++;
        const msg = `[worker-agent] Authentication rejected by coordinator (HTTP 401). Check DISTRIBUTED_AUTH_TOKEN.`;
        logger.error(msg);
        if (failFast) throw new Error(msg);
        await sleep(maxPollIntervalMs, runSignal);
        continue;
      }

      if (claimRes.status === 409 && claimRes.data?.code === "VERSION_MISMATCH") {
        stats.versionMismatches++;
        const mismatchText = JSON.stringify(claimRes.data.mismatches || []);
        const msg = `[worker-agent] Worker version mismatch with coordinator: ${mismatchText}`;
        logger.error(msg);
        if (failFast) throw new Error(msg);
        await sleep(maxPollIntervalMs, runSignal);
        continue;
      }

      if (!claimRes.ok) {
        if (runOnce && hasSeenWork) {
          consecutiveDisconnectsAfterWork++;
          if (consecutiveDisconnectsAfterWork >= runOnceDisconnectLimit) {
            logger.log(
              `[worker-agent] Coordinator unavailable (HTTP ${claimRes.status}, ${consecutiveDisconnectsAfterWork} consecutive error(s)) after run activity; exiting run-once worker.`,
            );
            break;
          }
        }
        logger.log(
          `[worker-agent] Unexpected claim response HTTP ${claimRes.status}; retrying in ${idleBackoffMs}ms...`,
        );
        await sleep(idleBackoffMs, runSignal);
        idleBackoffMs = Math.min(maxPollIntervalMs, Math.floor(idleBackoffMs * 1.5));
        continue;
      }

      consecutiveDisconnectsAfterWork = 0;
      const task = claimRes.data?.task;
      if (runSignal.aborted) {
        if (task) {
          stats.tasksCancelled++;
          await reportFailureBestEffort(task, new Error("Worker shutting down"), true);
        }
        break;
      }
      if (claimRes.data?.activeRun || task) {
        hasSeenWork = true;
      }
      if (!task) {
        if (runOnce && !claimRes.data?.activeRun) break;
        const waitMs = normalizePositiveInt(claimRes.data?.retryAfterMs, pollIntervalMs);
        idleBackoffMs = pollIntervalMs;
        await sleep(waitMs, runSignal);
        continue;
      }

      idleBackoffMs = pollIntervalMs;
      const taskAbort = new AbortController();
      let cancelledByCoordinator = false;
      let timedOutLocally = false;
      let cancelReason = null;

      const onOuterAbort = () => taskAbort.abort();
      if (runSignal.aborted) {
        taskAbort.abort();
      } else {
        runSignal.addEventListener("abort", onOuterAbort, { once: true });
      }

      const leaseTtlMs = normalizePositiveInt(task.leaseTtlMs, 60000);
      const taskTimeoutMs = configuredTaskTimeoutMs ?? Math.max(leaseTtlMs * 5, 300000);
      const execTimeoutTimer = setTimeout(() => {
        if (taskAbort.signal.aborted) return;
        timedOutLocally = true;
        cancelReason = `TASK_TIMEOUT (${taskTimeoutMs}ms)`;
        taskAbort.abort();
      }, taskTimeoutMs);
      execTimeoutTimer.unref?.();

      const heartbeatMs = Math.max(
        200,
        Math.min(
          normalizePositiveInt(
            options.heartbeatIntervalMs ?? process.env.WORKER_HEARTBEAT_MS,
            normalizePositiveInt(task.heartbeatIntervalMs, Math.floor(leaseTtlMs / 4)),
          ),
          Math.max(200, Math.floor(leaseTtlMs / 2)),
        ),
      );

      let lastLeaseConfirmedAt = Date.now();
      let heartbeatInFlight = false;
      const hbTimer = setInterval(async () => {
        if (heartbeatInFlight || taskAbort.signal.aborted) return;
        heartbeatInFlight = true;
        try {
          const hbRes = await postJson(
            "/api/distributed/heartbeat",
            {
              workerId,
              runId: task.runId,
              stageId: task.stageId,
              taskId: task.taskId,
              leaseId: task.leaseId,
              compatibility,
            },
            {
              timeoutMs: Math.min(requestTimeoutMs, Math.max(2000, Math.floor(leaseTtlMs / 2))),
              abortSignal: taskAbort.signal,
            },
          );
          if (hbRes.ok) {
            lastLeaseConfirmedAt = Date.now();
          } else if (hbRes.status === 409 || hbRes.data?.cancel) {
            cancelledByCoordinator = true;
            cancelReason = hbRes.data?.code || `HTTP ${hbRes.status}`;
            taskAbort.abort();
          }
        } catch {
          if (Date.now() - lastLeaseConfirmedAt >= leaseTtlMs) {
            cancelledByCoordinator = true;
            cancelReason = "HEARTBEAT_TIMEOUT";
            taskAbort.abort();
          }
        } finally {
          heartbeatInFlight = false;
        }
      }, heartbeatMs);
      hbTimer.unref?.();

      try {
        const execResult = customExecuteTask
          ? await customExecuteTask(task.payload, {
              threads,
              task,
              signal: taskAbort.signal,
            })
          : await warmWorker.run(task.payload, { signal: taskAbort.signal });
        clearTimeout(execTimeoutTimer);
        clearInterval(hbTimer);

        if (timedOutLocally) {
          stats.tasksFailed++;
          const timeoutErr = new Error(`Task execution timed out after ${taskTimeoutMs}ms`);
          logger.error(`[worker-agent] Task ${task.stageId}/${task.taskId} timed out after ${taskTimeoutMs}ms`);
          await reportFailureBestEffort(task, timeoutErr, true);
          continue;
        }

        if (cancelledByCoordinator || taskAbort.signal.aborted) {
          stats.tasksCancelled++;
          continue;
        }

        const submitRes = await submitResultWithRetry({
          workerId,
          runId: task.runId,
          stageId: task.stageId,
          taskId: task.taskId,
          leaseId: task.leaseId,
          compatibility,
          result: {
            results: execResult.results,
            seconds: execResult.seconds,
            gamesPerSec: execResult.gamesPerSec,
            threads: execResult.threads ?? threads,
          },
        });

        if (submitRes.ok) {
          stats.tasksCompleted++;
          const taskGames = (execResult.results || []).reduce((acc, r) => acc + (r.games || 0), 0);
          stats.gamesCompleted += taskGames;
        } else {
          logger.log(
            `[worker-agent] Result for ${task.stageId}/${task.taskId} not accepted (HTTP ${submitRes.status}, code=${submitRes.data?.code || "unknown"})`,
          );
        }
      } catch (err) {
        clearTimeout(execTimeoutTimer);
        clearInterval(hbTimer);
        if (timedOutLocally) {
          stats.tasksFailed++;
          const timeoutErr = new Error(`Task execution timed out after ${taskTimeoutMs}ms`);
          logger.error(`[worker-agent] Task ${task.stageId}/${task.taskId} timed out after ${taskTimeoutMs}ms`);
          await reportFailureBestEffort(task, timeoutErr, true);
        } else if (cancelledByCoordinator) {
          stats.tasksCancelled++;
          logger.log(
            `[worker-agent] Cancelled ${task.stageId}/${task.taskId} (${cancelReason})`,
          );
        } else if (runSignal.aborted) {
          stats.tasksCancelled++;
          await reportFailureBestEffort(task, new Error("Worker shutting down"), true);
          break;
        } else {
          stats.tasksFailed++;
          logger.error(
            `[worker-agent] Task ${task.stageId}/${task.taskId} failed: ${redact(err)}`,
          );
          await reportFailureBestEffort(task, err, true);
        }
      } finally {
        clearTimeout(execTimeoutTimer);
        clearInterval(hbTimer);
        runSignal.removeEventListener("abort", onOuterAbort);
      }
    }
    } catch (err) {
      if (!fatalError) fatalError = err;
      internalAbort.abort();
    } finally {
      warmWorker?.close();
    }
  }

  try {
    await Promise.all(Array.from({ length: concurrency }, (_, idx) => runSlot(idx)));
  } finally {
    outerSignal?.removeEventListener("abort", onOuterAbortSignal);
  }
  if (fatalError) {
    throw fatalError;
  }
  logger.log(
    `[worker-agent] Worker ${workerId} stopped (completed=${stats.tasksCompleted} tasks, ${stats.gamesCompleted} games)`,
  );
  return stats;
}

if (process.argv[1] && path.resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
  const controller = new AbortController();
  const onShutdown = (sig) => {
    console.log(`[worker-agent] Received ${sig}; shutting down cleanly...`);
    controller.abort();
  };
  process.on("SIGINT", () => onShutdown("SIGINT"));
  process.on("SIGTERM", () => onShutdown("SIGTERM"));

  try {
    await runWorkerAgent({ signal: controller.signal });
  } catch (err) {
    console.error("[worker-agent] Fatal error:", err);
    process.exitCode = 1;
  }
}
