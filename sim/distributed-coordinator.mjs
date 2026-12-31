import http from "node:http";
import { randomUUID } from "node:crypto";
import { existsSync, mkdirSync, readFileSync, rmSync } from "node:fs";
import path from "node:path";
import { performance } from "node:perf_hooks";
import { hashJsonData, normalizePositiveInt } from "../src/freshness.mjs";
import {
  CHECKPOINT_VERSION,
  DISTRIBUTED_PROTOCOL_VERSION,
  aggregateTaskResults,
  atomicWriteJson,
  checkWorkerCompatibility,
  formatErrorDetail,
  isLoopbackHost,
  resolveAuthToken,
  resolveWorkerThreads,
  splitEvaluationIntoTasks,
  validateAndSanitizeTaskResult,
  verifyBearerToken,
} from "./distributed-protocol.mjs";
import { runWorkerAgent } from "./worker-agent.mjs";

const MAX_BODY_BYTES = 8 * 1024 * 1024;
const LOCAL_WORKER_PREFIX = "local-worker-";

class HttpError extends Error {
  constructor(status, code, message) {
    super(message);
    this.status = status;
    this.code = code;
  }
}

function readJsonBody(req, maxBytes = MAX_BODY_BYTES) {
  return new Promise((resolve, reject) => {
    let total = 0;
    const chunks = [];
    req.on("data", (chunk) => {
      total += chunk.length;
      if (total > maxBytes) {
        reject(new HttpError(413, "PAYLOAD_TOO_LARGE", "Payload too large"));
        req.destroy();
        return;
      }
      chunks.push(chunk);
    });
    req.on("end", () => {
      const raw = Buffer.concat(chunks).toString("utf8").trim();
      if (!raw) return resolve({});
      try {
        const parsed = JSON.parse(raw);
        if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) {
          reject(new HttpError(400, "INVALID_JSON", "JSON body must be an object"));
          return;
        }
        resolve(parsed);
      } catch {
        reject(new HttpError(400, "INVALID_JSON", "Invalid JSON body"));
      }
    });
    req.on("error", reject);
  });
}

function sendJson(res, status, data) {
  const body = JSON.stringify(data);
  res.writeHead(status, {
    "Content-Type": "application/json; charset=utf-8",
    "Cache-Control": "no-store",
  });
  res.end(body);
}

function getLoopbackBaseUrl(host, port) {
  const normalized = String(host || "127.0.0.1").trim();
  if (normalized === "0.0.0.0" || normalized === "") return `http://127.0.0.1:${port}`;
  if (normalized === "::" || normalized === "[::]") return `http://[::1]:${port}`;
  if (normalized.includes(":") && !normalized.startsWith("[")) return `http://[${normalized}]:${port}`;
  return `http://${normalized}:${port}`;
}

function isLegalDeckForTrio(entry, trio) {
  if (
    !entry ||
    typeof entry !== "object" ||
    Array.isArray(entry) ||
    typeof entry.name !== "string" ||
    entry.trio !== trio.id ||
    !Array.isArray(entry.legends) ||
    entry.legends.length !== trio.legends.length ||
    !entry.legends.every((id, idx) => id === trio.legends[idx]) ||
    !Array.isArray(entry.main) ||
    entry.main.length !== 40
  ) {
    return false;
  }
  const remaining = new Map(Object.entries(trio.pool));
  for (const cardId of entry.main) {
    const left = remaining.get(cardId) || 0;
    if (left <= 0) return false;
    remaining.set(cardId, left - 1);
  }
  return true;
}

function sameSimSettings(a, b) {
  return Boolean(
    a &&
      b &&
      a.bot === b.bot &&
      a.population === b.population &&
      a.generations === b.generations &&
      a.gamesPerOpp === b.gamesPerOpp &&
      a.finalGamesPerOpp === b.finalGamesPerOpp,
  );
}

export function createDistributedCoordinator(options = {}) {
  const host = String(options.host ?? process.env.COORDINATOR_HOST ?? "127.0.0.1").trim() || "127.0.0.1";
  const requestedPort = options.port ?? (process.env.COORDINATOR_PORT !== undefined ? Number(process.env.COORDINATOR_PORT) : 3100);
  const port = Number.isInteger(requestedPort) && requestedPort >= 0 && requestedPort <= 65535 ? requestedPort : 3100;
  const authToken = resolveAuthToken({
    token: options.authToken,
    tokenFile: options.authTokenFile,
  });
  if (!isLoopbackHost(host) && !authToken) {
    throw new Error(
      `Refusing to bind distributed coordinator to non-loopback host "${host}" without DISTRIBUTED_AUTH_TOKEN.`,
    );
  }

  const compatibility = options.compatibility;
  if (!compatibility) {
    throw new Error("Coordinator requires compatibility stamp");
  }

  const leaseTtlMs = normalizePositiveInt(
    options.leaseTtlMs ?? process.env.DISTRIBUTED_LEASE_TTL_MS,
    60000,
  );
  const heartbeatIntervalMs = Math.max(
    100,
    Math.min(
      normalizePositiveInt(
        options.heartbeatIntervalMs ?? process.env.DISTRIBUTED_HEARTBEAT_MS,
        Math.max(1000, Math.floor(leaseTtlMs / 4)),
      ),
      Math.max(100, Math.floor(leaseTtlMs / 2)),
    ),
  );
  const pollIntervalMs = normalizePositiveInt(
    options.pollIntervalMs ?? process.env.DISTRIBUTED_POLL_MS,
    1500,
  );
  const targetGamesPerTask = normalizePositiveInt(
    options.targetGamesPerTask ?? process.env.DISTRIBUTED_TARGET_GAMES,
    44,
  );
  const maxDecksPerTask = normalizePositiveInt(
    options.maxDecksPerTask ?? process.env.DISTRIBUTED_MAX_DECKS_PER_TASK,
    1,
  );
  const maxTaskAttempts = normalizePositiveInt(
    options.maxTaskAttempts ?? process.env.DISTRIBUTED_MAX_TASK_ATTEMPTS,
    8,
  );
  const maxTaskFailures = normalizePositiveInt(
    options.maxTaskFailures ?? process.env.DISTRIBUTED_MAX_TASK_FAILURES,
    4,
  );
  const checkpointPath =
    options.checkpointPath !== undefined
      ? options.checkpointPath
      : process.env.DISTRIBUTED_CHECKPOINT_FILE || null;
  const checkpointIntervalMs = options.checkpointIntervalMs !== undefined
    ? Math.max(0, Math.floor(Number(options.checkpointIntervalMs) || 0))
    : Math.max(0, Math.floor(Number(process.env.DISTRIBUTED_CHECKPOINT_INTERVAL_MS ?? 3000) || 0));
  const collectionCheckIntervalMs = options.collectionCheckIntervalMs !== undefined
    ? Math.max(0, Math.floor(Number(options.collectionCheckIntervalMs) || 0))
    : Math.max(0, Math.floor(Number(process.env.DISTRIBUTED_COLLECTION_CHECK_MS ?? 15000) || 0));
  const localWorkerEnabled = Boolean(
    options.localWorker ?? process.env.COORDINATOR_LOCAL_WORKER === "1",
  );
  const rawFallbackDelay =
    options.localFallbackDelayMs !== undefined
      ? Number(options.localFallbackDelayMs)
      : Number(process.env.DISTRIBUTED_LOCAL_FALLBACK_MS ?? 30000);
  const localFallbackDelayMs =
    Number.isFinite(rawFallbackDelay) && rawFallbackDelay > 0 ? Math.floor(rawFallbackDelay) : 0;
  const localWorkerThreads = resolveWorkerThreads({
    requested:
      options.localWorkerThreads ??
      process.env.COORDINATOR_LOCAL_THREADS ??
      process.env.SIM_THREADS,
  });
  const localWorkerFactory = options.localWorkerFactory || runWorkerAgent;
  const fleetWorkerPath = options.fleetWorkerPath;
  const logger = options.logger || console;

  let activeRun = null;
  let activeStage = null;
  let listeningPort = null;
  let startingPromise = null;
  let closingServerPromise = null;
  let closed = false;
  let localWorkerAbort = null;
  let localWorkerPromise = null;
  let lastRemoteActivityAt = 0;

  const MAX_COMPLETED_RECEIPTS = 512;
  const completedReceipts = new Map();
  const workers = new Map();
  const counters = {
    claims: 0,
    heartbeats: 0,
    acceptedResults: 0,
    duplicateResults: 0,
    lateOrRejectedResults: 0,
    versionMismatches: 0,
    authFailures: 0,
    expiredLeases: 0,
    taskFailures: 0,
    localFallbackActivations: 0,
  };

  function recordCompletedReceipt(runId, stageId, taskId, leaseId) {
    const key = `${runId}:${stageId}:${taskId}`;
    completedReceipts.set(key, leaseId);
    while (completedReceipts.size > MAX_COMPLETED_RECEIPTS) {
      const oldestKey = completedReceipts.keys().next().value;
      completedReceipts.delete(oldestKey);
    }
  }

  function closeServerOnce() {
    if (!server.listening && listeningPort === null) return Promise.resolve();
    if (!closingServerPromise) {
      closingServerPromise = new Promise((resolve) => {
        server.close(() => resolve());
        server.closeAllConnections?.();
      }).finally(() => {
        listeningPort = null;
        closingServerPromise = null;
      });
    }
    return closingServerPromise;
  }

  function isLocalWorker(workerId) {
    return typeof workerId === "string" && workerId.startsWith(LOCAL_WORKER_PREFIX);
  }

  function touchWorker(workerId, workerInfo) {
    if (!workerId) return;
    const now = Date.now();
    const existing = workers.get(workerId) || {
      workerId,
      isLocal: isLocalWorker(workerId),
      firstSeenAt: now,
      lastSeenAt: now,
      tasksCompleted: 0,
      gamesCompleted: 0,
      tasksFailed: 0,
      info: null,
    };
    existing.lastSeenAt = now;
    if (workerInfo && typeof workerInfo === "object") {
      existing.info = {
        hostname: String(workerInfo.hostname || ""),
        arch: String(workerInfo.arch || ""),
        platform: String(workerInfo.platform || ""),
        threads: Number(workerInfo.threads || 0),
        concurrency: Number(workerInfo.concurrency || 0),
      };
    }
    workers.set(workerId, existing);
    if (!existing.isLocal) {
      lastRemoteActivityAt = now;
    }
  }

  function startLocalWorkerIfNeeded(reason) {
    if (closed || localWorkerPromise || listeningPort === null) return;
    const workerId = `${LOCAL_WORKER_PREFIX}${process.pid}-${randomUUID().slice(0, 8)}`;
    const controller = new AbortController();
    localWorkerAbort = controller;
    if (reason === "fallback") counters.localFallbackActivations++;
    logger.log(
      `[coordinator] Starting embedded local worker (${reason}, threads=${localWorkerThreads})...`,
    );
    const coordinatorUrl = getLoopbackBaseUrl(host, listeningPort);
    localWorkerPromise = Promise.resolve()
      .then(() =>
        localWorkerFactory({
          coordinatorUrl,
          authToken,
          allowInsecureHttp: true, // In-process local worker talking to this coordinator's own bound listener
          workerId,
          threads: localWorkerThreads,
          concurrency: 1,
          pollIntervalMs: Math.min(500, pollIntervalMs),
          maxPollIntervalMs: Math.min(2000, pollIntervalMs),
          compatibility,
          fleetWorkerPath,
          logger,
          signal: controller.signal,
        }),
      )
      .catch((err) => {
        if (!controller.signal.aborted) {
          logger.error(`[coordinator] Local worker stopped with error: ${formatErrorDetail(err)}`);
        }
      })
      .finally(() => {
        if (localWorkerAbort === controller) {
          localWorkerAbort = null;
          localWorkerPromise = null;
        }
      });
  }

  async function stopLocalWorker() {
    if (localWorkerAbort) {
      localWorkerAbort.abort();
    }
    if (localWorkerPromise) {
      await localWorkerPromise;
    }
  }

  function failActiveStage(err) {
    if (!activeStage || activeStage.settled) return;
    const stage = activeStage;
    stage.settled = true;
    activeStage = null;
    if (activeRun) activeRun.activeStageId = null;
    stage.cleanup();
    stage.reject(err);
  }

  function cancelActiveStage(reason) {
    if (!activeStage || activeStage.settled) return;
    const stage = activeStage;
    stage.settled = true;
    activeStage = null;
    if (activeRun) activeRun.activeStageId = null;
    stage.cleanup();
    stage.resolve({
      cancelled: true,
      reason,
      result: null,
      stats: stage.buildStats(),
    });
  }

  function reclaimExpiredLeases(now = Date.now()) {
    if (!activeStage || activeStage.settled) return;
    for (const task of activeStage.tasks) {
      if (task.status === "leased" && task.leaseExpiresAt <= now) {
        const previousWorker = task.leasedBy;
        task.status = "pending";
        task.leaseId = null;
        task.leasedBy = null;
        task.leasedAt = 0;
        task.leaseExpiresAt = 0;
        task.expiredLeases++;
        counters.expiredLeases++;
        logger.log(
          `[coordinator] Lease expired for ${activeStage.stageId}/${task.taskId} (worker=${previousWorker}, attempts=${task.attempts}/${maxTaskAttempts}); requeued.`,
        );
        if (task.attempts >= maxTaskAttempts) {
          failActiveStage(
            new Error(
              `Task ${activeStage.stageId}/${task.taskId} exceeded max attempts (${maxTaskAttempts}) after repeated lease expirations`,
            ),
          );
          return;
        }
      }
    }
  }

  function findNextPendingTask() {
    if (!activeStage || activeStage.settled) return null;
    let chosen = null;
    for (const task of activeStage.tasks) {
      if (task.status !== "pending") continue;
      if (!chosen || task.attempts < chosen.attempts) {
        chosen = task;
        if (chosen.attempts === 0) break;
      }
    }
    return chosen;
  }

  function flushStageCheckpoint(force = false) {
    if (!activeStage || !activeStage.onProgressCheckpoint) return true;
    const now = Date.now();
    if (!force && checkpointIntervalMs > 0 && now - activeStage.lastCheckpointAt < checkpointIntervalMs) {
      return true;
    }
    const completedTasks = Object.fromEntries(activeStage.completedMap.entries());
    try {
      activeStage.onProgressCheckpoint({
        stageId: activeStage.stageId,
        stageSpecHash: activeStage.stageSpecHash,
        completedTasks,
      });
      activeStage.lastCheckpointAt = now;
      return true;
    } catch (err) {
      logger.error(`[coordinator] Failed to persist checkpoint: ${formatErrorDetail(err)}`);
      failActiveStage(new Error(`Checkpoint persistence failed: ${formatErrorDetail(err)}`));
      return false;
    }
  }

  function checkStageComplete() {
    if (!activeStage || activeStage.settled) return;
    if (activeStage.completedMap.size < activeStage.requiredTaskCount) return;
    const stage = activeStage;
    stage.settled = true;
    activeStage = null;
    if (activeRun) activeRun.activeStageId = null;
    stage.cleanup();
    const aggregated = stage.assembleResults();
    stage.resolve({
      cancelled: false,
      reason: null,
      result: aggregated,
      stats: stage.buildStats(),
    });
  }

  function buildStatusSnapshot() {
    reclaimExpiredLeases(Date.now());
    const stageSummary = activeStage
      ? {
          stageId: activeStage.stageId,
          totalTasks: activeStage.tasks.length,
          pendingTasks: activeStage.tasks.filter((t) => t.status === "pending").length,
          leasedTasks: activeStage.tasks.filter((t) => t.status === "leased").length,
          completedTasks: activeStage.completedMap.size + activeStage.cachedTaskCount,
          cachedTasks: activeStage.cachedTaskCount,
          totalGames: activeStage.totalGames,
          completedGames: activeStage.completedGames,
        }
      : null;

    const elapsedSeconds = activeRun ? Math.max(0.001, (performance.now() - activeRun.startedPerfMs) / 1000) : 0;
    const gamesPerSec = activeRun ? Number((activeRun.completedGames / elapsedSeconds).toFixed(2)) : 0;

    return {
      ok: true,
      protocolVersion: DISTRIBUTED_PROTOCOL_VERSION,
      compatibility,
      activeRun: activeRun
        ? {
            runId: activeRun.runId,
            fingerprint: activeRun.fingerprint,
            collectionHash: activeRun.collectionHash,
            startedAt: activeRun.startedAt,
            completedTasks: activeRun.completedTasks,
            completedGames: activeRun.completedGames,
            elapsedSeconds: Number(elapsedSeconds.toFixed(3)),
            gamesPerSec,
            stage: stageSummary,
          }
        : null,
      workers: [...workers.values()],
      counters: { ...counters },
    };
  }

  function requireCompatibility(body, res) {
    const check = checkWorkerCompatibility(compatibility, body?.compatibility);
    if (!check.compatible) {
      counters.versionMismatches++;
      sendJson(res, 409, {
        ok: false,
        code: "VERSION_MISMATCH",
        error: "Worker version/artifacts do not match coordinator",
        expected: compatibility,
        reported: body?.compatibility ?? null,
        mismatches: check.mismatches,
      });
      return false;
    }
    return true;
  }

  const server = http.createServer(async (req, res) => {
    try {
      const url = new URL(req.url || "/", `http://${req.headers.host || "localhost"}`);
      const pathname = url.pathname;

      if (req.method === "GET" && (pathname === "/healthz" || pathname === "/livez")) {
        return sendJson(res, 200, {
          ok: true,
          protocolVersion: DISTRIBUTED_PROTOCOL_VERSION,
          activeRun: Boolean(activeRun),
        });
      }

      if (pathname.startsWith("/api/distributed/")) {
        if (!verifyBearerToken(req.headers.authorization, authToken)) {
          counters.authFailures++;
          return sendJson(res, 401, {
            ok: false,
            code: "UNAUTHORIZED",
            error: "Missing or invalid bearer token",
          });
        }
      }

      if (req.method === "GET" && pathname === "/api/distributed/status") {
        return sendJson(res, 200, buildStatusSnapshot());
      }

      if (req.method === "POST" && pathname === "/api/distributed/claim") {
        const body = await readJsonBody(req);
        if (!requireCompatibility(body, res)) return;
        const workerId = typeof body.workerId === "string" && body.workerId.trim() ? body.workerId.trim() : null;
        if (!workerId) {
          return sendJson(res, 400, { ok: false, code: "MISSING_WORKER_ID", error: "workerId is required" });
        }
        touchWorker(workerId, body.workerInfo);

        const now = Date.now();
        reclaimExpiredLeases(now);

        if (!activeRun || !activeStage || activeStage.settled) {
          return sendJson(res, 200, {
            ok: true,
            activeRun: Boolean(activeRun),
            task: null,
            retryAfterMs: pollIntervalMs,
          });
        }

        const task = findNextPendingTask();
        if (!task) {
          return sendJson(res, 200, {
            ok: true,
            activeRun: true,
            task: null,
            retryAfterMs: Math.min(pollIntervalMs, Math.max(250, Math.floor(leaseTtlMs / 4))),
          });
        }

        const leaseId = randomUUID();
        task.status = "leased";
        task.leaseId = leaseId;
        task.leasedBy = workerId;
        task.leasedAt = now;
        task.leaseExpiresAt = now + leaseTtlMs;
        task.attempts++;
        counters.claims++;

        return sendJson(res, 200, {
          ok: true,
          activeRun: true,
          task: {
            runId: activeRun.runId,
            stageId: activeStage.stageId,
            taskId: task.taskId,
            leaseId,
            attempt: task.attempts,
            leaseTtlMs,
            heartbeatIntervalMs,
            payload: task.payload,
          },
        });
      }

      if (req.method === "POST" && pathname === "/api/distributed/heartbeat") {
        const body = await readJsonBody(req);
        if (!requireCompatibility(body, res)) return;
        const workerId = typeof body.workerId === "string" ? body.workerId.trim() : "";
        touchWorker(workerId, body.workerInfo);

        if (!activeRun || body.runId !== activeRun.runId) {
          return sendJson(res, 409, {
            ok: false,
            code: "RUN_SUPERSEDED",
            cancel: true,
            error: "Run is no longer active",
          });
        }
        if (!activeStage || activeStage.settled || body.stageId !== activeStage.stageId) {
          return sendJson(res, 409, {
            ok: false,
            code: "STAGE_SUPERSEDED",
            cancel: true,
            error: "Stage is no longer active",
          });
        }

        const stage = activeStage;
        const now = Date.now();
        reclaimExpiredLeases(now);
        if (!activeStage || activeStage !== stage || activeStage.settled) {
          return sendJson(res, 409, {
            ok: false,
            code: "LEASE_LOST",
            cancel: true,
            error: "Stage ended after lease expiration",
          });
        }
        const task = activeStage.tasksById.get(body.taskId);
        if (!task || task.status !== "leased" || task.leaseId !== body.leaseId) {
          return sendJson(res, 409, {
            ok: false,
            code: "LEASE_LOST",
            cancel: true,
            error: "Lease expired or superseded",
          });
        }

        task.leaseExpiresAt = now + leaseTtlMs;
        counters.heartbeats++;
        return sendJson(res, 200, {
          ok: true,
          leaseExpiresAt: task.leaseExpiresAt,
        });
      }

      if (req.method === "POST" && pathname === "/api/distributed/result") {
        const body = await readJsonBody(req);
        if (!requireCompatibility(body, res)) return;
        const workerId = typeof body.workerId === "string" ? body.workerId.trim() : "";
        touchWorker(workerId, body.workerInfo);

        if (!activeRun || body.runId !== activeRun.runId) {
          counters.lateOrRejectedResults++;
          return sendJson(res, 409, {
            ok: false,
            accepted: false,
            code: "RUN_SUPERSEDED",
            error: "Run is no longer active",
          });
        }
        if (!activeStage || activeStage.settled || body.stageId !== activeStage.stageId) {
          const receiptKey = `${body.runId}:${body.stageId}:${body.taskId}`;
          if (completedReceipts.has(receiptKey)) {
            if (completedReceipts.get(receiptKey) === body.leaseId) {
              counters.duplicateResults++;
              return sendJson(res, 200, {
                ok: true,
                accepted: true,
                duplicate: true,
              });
            }
            counters.lateOrRejectedResults++;
            return sendJson(res, 409, {
              ok: false,
              accepted: false,
              code: "DUPLICATE_OR_LATE_RESULT",
              error: "Task already completed by another lease",
            });
          }
          counters.lateOrRejectedResults++;
          return sendJson(res, 409, {
            ok: false,
            accepted: false,
            code: "STAGE_SUPERSEDED",
            error: "Stage is no longer active",
          });
        }

        const task = activeStage.tasksById.get(body.taskId);
        if (!task) {
          counters.lateOrRejectedResults++;
          return sendJson(res, 404, {
            ok: false,
            accepted: false,
            code: "TASK_NOT_FOUND",
            error: "Unknown taskId",
          });
        }

        if (task.status === "completed") {
          if (task.completedByLeaseId === body.leaseId) {
            counters.duplicateResults++;
            return sendJson(res, 200, {
              ok: true,
              accepted: true,
              duplicate: true,
            });
          }
          counters.lateOrRejectedResults++;
          return sendJson(res, 409, {
            ok: false,
            accepted: false,
            code: "DUPLICATE_OR_LATE_RESULT",
            error: "Task already completed by another lease",
          });
        }

        const stage = activeStage;
        const now = Date.now();
        reclaimExpiredLeases(now);
        if (!activeStage || activeStage !== stage || activeStage.settled) {
          counters.lateOrRejectedResults++;
          return sendJson(res, 409, {
            ok: false,
            accepted: false,
            code: "LEASE_EXPIRED_OR_MISMATCH",
            error: "Stage ended after lease expiration",
          });
        }
        if (task.status !== "leased" || task.leaseId !== body.leaseId) {
          counters.lateOrRejectedResults++;
          return sendJson(res, 409, {
            ok: false,
            accepted: false,
            code: "LEASE_EXPIRED_OR_MISMATCH",
            error: "Lease expired or does not match active assignment",
          });
        }

        const validated = validateAndSanitizeTaskResult(task, body.result?.results);
        if (!validated.ok) {
          counters.lateOrRejectedResults++;
          counters.taskFailures++;
          task.failures++;
          task.status = "pending";
          task.leaseId = null;
          task.leasedBy = null;
          task.leasedAt = 0;
          task.leaseExpiresAt = 0;
          const workerRec = workers.get(workerId);
          if (workerRec) workerRec.tasksFailed++;
          if (task.failures >= maxTaskFailures || task.attempts >= maxTaskAttempts) {
            failActiveStage(
              new Error(`Task ${activeStage.stageId}/${task.taskId} failed validation repeatedly: ${validated.error}`),
            );
          }
          return sendJson(res, 422, {
            ok: false,
            accepted: false,
            code: "INVALID_RESULT",
            error: validated.error,
          });
        }

        stage.completedMap.set(task.taskId, validated.results);
        const isLastTask = stage.completedMap.size === stage.requiredTaskCount;
        if (!flushStageCheckpoint(isLastTask)) {
          stage.completedMap.delete(task.taskId);
          return sendJson(res, 500, {
            ok: false,
            accepted: false,
            code: "CHECKPOINT_WRITE_FAILED",
            error: "Coordinator failed to persist durable checkpoint",
          });
        }

        task.status = "completed";
        task.leaseId = null;
        task.leasedBy = null;
        task.leasedAt = 0;
        task.leaseExpiresAt = 0;
        task.completedByWorkerId = workerId;
        task.completedByLeaseId = body.leaseId;
        task.completedAt = now;
        recordCompletedReceipt(activeRun.runId, stage.stageId, task.taskId, body.leaseId);

        activeStage.completedGames += task.totalGames;
        activeRun.completedTasks++;
        activeRun.completedGames += task.totalGames;
        counters.acceptedResults++;

        const workerRec = workers.get(workerId);
        if (workerRec) {
          workerRec.tasksCompleted++;
          workerRec.gamesCompleted += task.totalGames;
        }

        checkStageComplete();

        return sendJson(res, 200, {
          ok: true,
          accepted: true,
          duplicate: false,
        });
      }

      if (req.method === "POST" && pathname === "/api/distributed/fail") {
        const body = await readJsonBody(req);
        if (!requireCompatibility(body, res)) return;
        const workerId = typeof body.workerId === "string" ? body.workerId.trim() : "";
        touchWorker(workerId, body.workerInfo);

        if (!activeRun || body.runId !== activeRun.runId || !activeStage || activeStage.settled || body.stageId !== activeStage.stageId) {
          return sendJson(res, 409, {
            ok: false,
            code: "RUN_OR_STAGE_SUPERSEDED",
          });
        }

        const stage = activeStage;
        const now = Date.now();
        reclaimExpiredLeases(now);
        if (!activeStage || activeStage !== stage || activeStage.settled) {
          return sendJson(res, 409, {
            ok: false,
            code: "LEASE_EXPIRED_OR_MISMATCH",
          });
        }
        const task = activeStage.tasksById.get(body.taskId);
        if (!task || task.status !== "leased" || task.leaseId !== body.leaseId) {
          return sendJson(res, 409, {
            ok: false,
            code: "LEASE_EXPIRED_OR_MISMATCH",
          });
        }

        task.status = "pending";
        task.leaseId = null;
        task.leasedBy = null;
        task.leasedAt = 0;
        task.leaseExpiresAt = 0;
        task.failures++;
        counters.taskFailures++;

        const workerRec = workers.get(workerId);
        if (workerRec) workerRec.tasksFailed++;

        const retryable = body.retryable !== false;
        logger.log(
          `[coordinator] Task ${activeStage.stageId}/${task.taskId} failed on ${workerId} (${body.error || "unknown error"}, failures=${task.failures}/${maxTaskFailures})`,
        );

        if (!retryable || task.failures >= maxTaskFailures || task.attempts >= maxTaskAttempts) {
          failActiveStage(
            new Error(
              `Task ${activeStage.stageId}/${task.taskId} failed permanently after ${task.failures} failure(s): ${body.error || "unknown error"}`,
            ),
          );
          return sendJson(res, 200, { ok: true, requeued: false });
        }

        return sendJson(res, 200, { ok: true, requeued: true });
      }

      return sendJson(res, 404, { ok: false, code: "NOT_FOUND", error: "Not found" });
    } catch (err) {
      if (err instanceof HttpError) {
        return sendJson(res, err.status, { ok: false, code: err.code, error: err.message });
      }
      return sendJson(res, 500, { ok: false, code: "INTERNAL_ERROR", error: err?.message || "Internal server error" });
    }
  });

  function saveCheckpoint(state) {
    if (!checkpointPath) return;
    mkdirSync(path.dirname(path.resolve(checkpointPath)), { recursive: true });
    atomicWriteJson(checkpointPath, {
      checkpointVersion: CHECKPOINT_VERSION,
      updatedAt: new Date().toISOString(),
      compatibility,
      ...state,
    });
  }

  function clearCheckpoint() {
    if (!checkpointPath) return;
    rmSync(checkpointPath, { force: true });
  }

  function loadCheckpoint({
    fingerprint,
    collectionHash,
    optimizerVersion,
    cardsHash,
    opponentsHash,
    simSettings,
    trios,
  }) {
    if (!checkpointPath || !existsSync(checkpointPath)) return null;
    try {
      const parsed = JSON.parse(readFileSync(checkpointPath, "utf8"));
      const compatCheck = checkWorkerCompatibility(compatibility, parsed?.compatibility);
      const validHeader =
        parsed &&
        typeof parsed === "object" &&
        !Array.isArray(parsed) &&
        parsed.checkpointVersion === CHECKPOINT_VERSION &&
        compatCheck.compatible &&
        parsed.fingerprint === fingerprint &&
        parsed.collectionHash === collectionHash &&
        parsed.optimizerVersion === String(optimizerVersion) &&
        parsed.cardsHash === cardsHash &&
        parsed.opponentsHash === opponentsHash &&
        sameSimSettings(parsed.simSettings, simSettings) &&
        Number.isInteger(parsed.rngState) &&
        parsed.rngState >= 0 &&
        parsed.rngState <= 0xffffffff;

      if (!validHeader) {
        logger.log("[coordinator] Discarding stale or incompatible checkpoint.");
        clearCheckpoint();
        return null;
      }

      const validPhase = parsed.phase === "evolve" || parsed.phase === "final";
      const elitesPerTrio = Math.min(2, simSettings.population);
      if (!validPhase || !Array.isArray(parsed.candidates)) {
        logger.log("[coordinator] Discarding malformed checkpoint (phase/candidates).");
        clearCheckpoint();
        return null;
      }

      const validTrioIndex =
        parsed.phase === "evolve"
          ? Number.isInteger(parsed.trioIndex) && parsed.trioIndex >= 0 && parsed.trioIndex < trios.length
          : parsed.trioIndex === trios.length;
      if (!validTrioIndex) {
        logger.log("[coordinator] Discarding malformed checkpoint (trioIndex).");
        clearCheckpoint();
        return null;
      }

      const expectedCandidateCount = parsed.trioIndex * elitesPerTrio;
      const validCandidates =
        parsed.candidates.length === expectedCandidateCount &&
        parsed.candidates.every((cand, idx) => {
          const ownerTrio = trios[Math.floor(idx / elitesPerTrio)];
          return Boolean(ownerTrio && isLegalDeckForTrio(cand, ownerTrio));
        });
      if (!validCandidates) {
        logger.log("[coordinator] Discarding malformed checkpoint (candidates mismatch or illegal deck).");
        clearCheckpoint();
        return null;
      }

      if (parsed.phase === "evolve") {
        const currentTrio = trios[parsed.trioIndex];
        const allowNullPop = parsed.generation === 0 && !parsed.currentStage;
        const validPop =
          (allowNullPop && parsed.population === null) ||
          (Array.isArray(parsed.population) &&
            parsed.population.length === simSettings.population &&
            parsed.population.every((deck) => isLegalDeckForTrio(deck, currentTrio)));
        const validIndices =
          Number.isInteger(parsed.generation) &&
          parsed.generation >= 0 &&
          parsed.generation < simSettings.generations &&
          validPop;
        if (!validIndices) {
          logger.log("[coordinator] Discarding malformed evolve checkpoint.");
          clearCheckpoint();
          return null;
        }
      }

      return parsed;
    } catch (err) {
      logger.log(`[coordinator] Discarding unreadable checkpoint (${formatErrorDetail(err)}).`);
      clearCheckpoint();
      return null;
    }
  }

  async function start() {
    if (closed) {
      throw new Error("Coordinator already closed");
    }
    if (listeningPort !== null) return getInfo();
    if (!startingPromise) {
      startingPromise = new Promise((resolve, reject) => {
        const onError = (err) => {
          server.off("listening", onListening);
          reject(err);
        };
        const onListening = () => {
          server.off("error", onError);
          const addr = server.address();
          listeningPort = typeof addr === "object" && addr ? addr.port : port;
          resolve();
        };
        server.once("error", onError);
        server.once("listening", onListening);
        server.listen(port, host);
      }).finally(() => {
        startingPromise = null;
      });
    }
    await startingPromise;
    if (closed) {
      await closeServerOnce();
      throw new Error("Coordinator closed during startup");
    }
    if (localWorkerEnabled) {
      startLocalWorkerIfNeeded("configured");
    }
    return getInfo();
  }

  function startRun({ fingerprint, collectionHash }) {
    if (activeStage) cancelActiveStage("run_replaced");
    completedReceipts.clear();
    activeRun = {
      runId: randomUUID(),
      fingerprint,
      collectionHash,
      startedAt: new Date().toISOString(),
      startedPerfMs: performance.now(),
      completedTasks: 0,
      completedGames: 0,
      activeStageId: null,
    };
    return activeRun.runId;
  }

  function cancelRun(reason = "cancelled") {
    cancelActiveStage(reason);
    completedReceipts.clear();
    activeRun = null;
  }

  function evaluateStage({
    stageId,
    decks,
    opponents,
    gamesPerOpp,
    baseSeed,
    bot,
    restoredStage = null,
    cachedDeckResults = null,
    duplicateDeckMap = null,
    onProgressCheckpoint = null,
    checkCollectionChanged = null,
  }) {
    if (!activeRun) {
      throw new Error("Cannot evaluate stage without an active run");
    }
    if (activeStage) {
      throw new Error(`Stage ${activeStage.stageId} is already active`);
    }

    const rawTasks = splitEvaluationIntoTasks({
      stageId,
      decks,
      opponents,
      gamesPerOpp,
      baseSeed,
      bot,
      targetGamesPerTask,
      maxDecksPerTask,
    });

    const stageSpecHash = hashJsonData({
      stageId,
      bot,
      baseSeed,
      gamesPerOpp,
      targetGamesPerTask,
      maxDecksPerTask,
      decks,
      opponentsHash: hashJsonData(opponents),
    });

    const skippedDeckIndices = new Set();
    if (cachedDeckResults) {
      for (const idx of cachedDeckResults.keys()) skippedDeckIndices.add(idx);
    }
    if (duplicateDeckMap) {
      for (const idx of duplicateDeckMap.keys()) skippedDeckIndices.add(idx);
    }

    const completedMap = new Map();
    const tasks = rawTasks.map((t) => {
      let allSkipped = skippedDeckIndices.size > 0;
      if (allSkipped) {
        for (let k = 0; k < t.deckCount; k++) {
          if (!skippedDeckIndices.has(t.deckStart + k)) {
            allSkipped = false;
            break;
          }
        }
      }
      return {
        ...t,
        status: allSkipped ? "cached" : "pending",
        leaseId: null,
        leasedBy: null,
        leasedAt: 0,
        leaseExpiresAt: 0,
        attempts: 0,
        failures: 0,
        expiredLeases: 0,
        completedByWorkerId: null,
        completedByLeaseId: null,
        completedAt: 0,
      };
    });
    const tasksById = new Map(tasks.map((t) => [t.taskId, t]));
    const activeTasks = tasks.filter((t) => t.status !== "cached");
    const cachedTaskCount = tasks.length - activeTasks.length;
    const requiredTaskCount = activeTasks.length;
    const totalGames = tasks.reduce((sum, t) => sum + t.totalGames, 0);
    const cachedGames = tasks
      .filter((t) => t.status === "cached")
      .reduce((sum, t) => sum + t.totalGames, 0);
    const activeDeckIndices = new Set();
    for (const t of activeTasks) {
      for (let k = 0; k < t.deckCount; k++) activeDeckIndices.add(t.deckStart + k);
    }
    const cachedDecks = decks.length - activeDeckIndices.size;
    let restoredGames = 0;

    if (
      restoredStage &&
      restoredStage.stageId === stageId &&
      restoredStage.stageSpecHash === stageSpecHash &&
      restoredStage.completedTasks &&
      typeof restoredStage.completedTasks === "object"
    ) {
      for (const [taskId, rawResult] of Object.entries(restoredStage.completedTasks)) {
        const task = tasksById.get(taskId);
        if (!task || task.status === "cached") continue;
        const validated = validateAndSanitizeTaskResult(task, rawResult);
        if (!validated.ok) continue;
        task.status = "completed";
        completedMap.set(taskId, validated.results);
        restoredGames += task.totalGames;
      }
      if (completedMap.size > 0) {
        logger.log(
          `[coordinator] Restored ${completedMap.size}/${requiredTaskCount} completed task(s) for ${stageId} from checkpoint.`,
        );
      }
    }

    const assembleResults = () => {
      const aggregated = aggregateTaskResults(decks, activeTasks, completedMap);
      if (cachedDeckResults) {
        for (const [deckIdx, rec] of cachedDeckResults.entries()) {
          aggregated.results[deckIdx] = { ...rec, name: decks[deckIdx].name };
        }
      }
      if (duplicateDeckMap) {
        for (const [dupIdx, primaryIdx] of duplicateDeckMap.entries()) {
          aggregated.results[dupIdx] = {
            ...aggregated.results[primaryIdx],
            name: decks[dupIdx].name,
          };
        }
      }
      return aggregated;
    };

    const restoredTaskCount = completedMap.size;
    const stageStartedPerfMs = performance.now();
    let stageRef = null;
    const buildStats = () => {
      const elapsedSeconds = Math.max(0.001, (performance.now() - stageStartedPerfMs) / 1000);
      const currentCompletedGames = stageRef ? stageRef.completedGames : cachedGames + restoredGames;
      const newlyCompletedGames = Math.max(0, currentCompletedGames - cachedGames - restoredGames);
      return {
        stageId,
        totalTasks: tasks.length,
        cachedTasks: cachedTaskCount,
        cachedDecks,
        completedTasks: completedMap.size + cachedTaskCount,
        restoredTasks: restoredTaskCount,
        totalGames,
        cachedGames,
        restoredGames,
        newlyCompletedGames,
        elapsedSeconds: Number(elapsedSeconds.toFixed(3)),
        gamesPerSec: Number((newlyCompletedGames / elapsedSeconds).toFixed(2)),
      };
    };

    if (completedMap.size >= requiredTaskCount) {
      return Promise.resolve({
        cancelled: false,
        reason: null,
        result: assembleResults(),
        stats: buildStats(),
      });
    }

    return new Promise((resolve, reject) => {
      const stageWaitingSince = Date.now();
      let sweepTimer = null;
      let collectionTimer = null;
      let checkingCollection = false;

      const cleanup = () => {
        if (sweepTimer) {
          clearInterval(sweepTimer);
          sweepTimer = null;
        }
        if (collectionTimer) {
          clearInterval(collectionTimer);
          collectionTimer = null;
        }
      };

      activeStage = {
        stageId,
        stageSpecHash,
        decks,
        tasks,
        activeTasks,
        cachedTaskCount,
        requiredTaskCount,
        tasksById,
        completedMap,
        totalGames,
        completedGames: cachedGames + restoredGames,
        lastCheckpointAt: Date.now(),
        onProgressCheckpoint,
        assembleResults,
        settled: false,
        resolve,
        reject,
        cleanup,
        buildStats,
      };
      stageRef = activeStage;
      activeRun.activeStageId = stageId;

      const sweepMs = Math.max(50, Math.min(1000, Math.floor(leaseTtlMs / 4)));
      sweepTimer = setInterval(() => {
        const now = Date.now();
        reclaimExpiredLeases(now);
        if (!activeStage || activeStage.settled) return;
        if (localFallbackDelayMs > 0 && !localWorkerPromise) {
          const hasPending = activeStage.tasks.some((t) => t.status === "pending");
          const idleSince = Math.max(stageWaitingSince, lastRemoteActivityAt);
          if (hasPending && now - idleSince >= localFallbackDelayMs) {
            startLocalWorkerIfNeeded("fallback");
          }
        }
      }, sweepMs);
      sweepTimer.unref?.();

      if (typeof checkCollectionChanged === "function" && collectionCheckIntervalMs > 0) {
        const stageSnapshot = activeStage;
        const runIdSnapshot = activeRun.runId;
        collectionTimer = setInterval(async () => {
          if (checkingCollection || activeStage !== stageSnapshot || stageSnapshot.settled) return;
          checkingCollection = true;
          try {
            const changed = await checkCollectionChanged();
            if (
              changed &&
              activeStage === stageSnapshot &&
              activeRun?.runId === runIdSnapshot &&
              !stageSnapshot.settled
            ) {
              logger.log(`[coordinator] Collection changed during ${stageId}; cancelling distributed stage.`);
              cancelRun("collection_changed");
            }
          } catch (err) {
            logger.log(`[coordinator] Mid-stage collection check failed: ${formatErrorDetail(err)}`);
          } finally {
            checkingCollection = false;
          }
        }, collectionCheckIntervalMs);
        collectionTimer.unref?.();
      }
    });
  }

  function getInfo() {
    const actualPort = listeningPort ?? port;
    return {
      host,
      port: actualPort,
      url: getLoopbackBaseUrl(host, actualPort),
      hasAuthToken: Boolean(authToken),
      compatibility,
      checkpointPath,
    };
  }

  async function close() {
    closed = true;
    cancelRun("coordinator_closed");
    if (startingPromise) {
      await startingPromise.catch(() => {});
    }
    await stopLocalWorker();
    await closeServerOnce();
  }

  return {
    server,
    start,
    close,
    getInfo,
    startRun,
    cancelRun,
    evaluateStage,
    saveCheckpoint,
    loadCheckpoint,
    clearCheckpoint,
    getStatus: buildStatusSnapshot,
    getCounters: () => ({ ...counters }),
  };
}
