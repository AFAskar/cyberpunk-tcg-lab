import { createHash, timingSafeEqual } from "node:crypto";
import { existsSync, readFileSync, renameSync, rmSync, writeFileSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { normalizePositiveInt } from "../src/freshness.mjs";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
export const DEFAULT_FLEET_WORKER_PATH = path.join(__dirname, "fleet-worker.mjs");
export const DISTRIBUTED_PROTOCOL_VERSION = "1";
export const CHECKPOINT_VERSION = 1;

const simEngineHashCache = new Map();
let tmpWriteSeq = 0;

export function computeFileSha256(filePath) {
  return createHash("sha256").update(readFileSync(filePath)).digest("hex");
}

export function computeSimEngineHash(workerPath = DEFAULT_FLEET_WORKER_PATH) {
  const resolved = path.resolve(workerPath);
  if (!simEngineHashCache.has(resolved)) {
    simEngineHashCache.set(resolved, computeFileSha256(resolved));
  }
  return simEngineHashCache.get(resolved);
}

export function buildCompatibilityStamp({
  protocolVersion = DISTRIBUTED_PROTOCOL_VERSION,
  optimizerVersion,
  simEngineHash,
  cardsHash,
  opponentsHash,
}) {
  return {
    protocolVersion: String(protocolVersion),
    optimizerVersion: String(optimizerVersion),
    simEngineHash: String(simEngineHash),
    cardsHash: String(cardsHash),
    opponentsHash: String(opponentsHash),
  };
}

export function checkWorkerCompatibility(expected, reported) {
  const fields = [
    "protocolVersion",
    "optimizerVersion",
    "simEngineHash",
    "cardsHash",
    "opponentsHash",
  ];
  const mismatches = [];
  if (!reported || typeof reported !== "object" || Array.isArray(reported)) {
    return {
      compatible: false,
      mismatches: fields.map((field) => ({
        field,
        expected: expected[field],
        reported: null,
      })),
    };
  }
  for (const field of fields) {
    const exp = String(expected[field] ?? "");
    const got = reported[field] == null ? null : String(reported[field]);
    if (got !== exp) {
      mismatches.push({ field, expected: exp, reported: got });
    }
  }
  return {
    compatible: mismatches.length === 0,
    mismatches,
  };
}

export function validateCoordinatorUrl(rawUrl, { allowInsecureHttp = false } = {}) {
  const trimmed = String(rawUrl || "").trim().replace(/\/+$/, "");
  if (!trimmed) {
    throw new Error("Missing COORDINATOR_URL for distributed pull worker");
  }
  let parsed;
  try {
    parsed = new URL(trimmed);
  } catch {
    throw new Error("Invalid COORDINATOR_URL: expected an http:// or https:// URL");
  }
  if (parsed.protocol !== "http:" && parsed.protocol !== "https:") {
    throw new Error(`Unsupported COORDINATOR_URL protocol "${parsed.protocol}" (expected http: or https:)`);
  }
  if (parsed.protocol === "http:" && !isLoopbackHost(parsed.hostname) && !allowInsecureHttp) {
    throw new Error(
      `Refusing to send bearer token over cleartext HTTP to non-loopback coordinator "${parsed.origin}". Use an https:// TLS endpoint, or set WORKER_ALLOW_INSECURE_HTTP=1 only when traffic is protected by an encrypted private tunnel/mesh.`,
    );
  }
  return trimmed;
}

function isIpv4Loopback(ip) {
  const parts = ip.split(".");
  if (parts.length !== 4) return false;
  const nums = parts.map((p) => (/^\d{1,3}$/.test(p) ? Number(p) : -1));
  return nums[0] === 127 && nums.every((n) => n >= 0 && n <= 255);
}

export function isLoopbackHost(host) {
  const raw = String(host || "").trim().toLowerCase();
  const normalized = raw.startsWith("[") && raw.endsWith("]") ? raw.slice(1, -1) : raw;
  if (normalized === "localhost" || normalized === "::1" || isIpv4Loopback(normalized)) {
    return true;
  }
  if (normalized.startsWith("::ffff:")) {
    const tail = normalized.slice(7);
    if (isIpv4Loopback(tail)) return true;
    const hexMatch = tail.match(/^([0-9a-f]{1,4}):([0-9a-f]{1,4})$/);
    if (hexMatch) {
      const hi = parseInt(hexMatch[1], 16);
      return (hi >> 8) === 127;
    }
  }
  return false;
}

export function resolveAuthToken({ token, tokenFile, env = process.env } = {}) {
  const direct = token ?? env.DISTRIBUTED_AUTH_TOKEN ?? env.COORDINATOR_TOKEN;
  let resolved = "";
  if (typeof direct === "string" && direct.trim().length > 0) {
    resolved = direct.trim();
  } else {
    const filePath = tokenFile ?? env.DISTRIBUTED_AUTH_TOKEN_FILE ?? env.COORDINATOR_TOKEN_FILE;
    if (typeof filePath === "string" && filePath.trim().length > 0) {
      resolved = readFileSync(filePath.trim(), "utf8").trim();
    }
  }
  if (resolved && /[\s\x00-\x1f\x7f]/.test(resolved)) {
    throw new Error(
      "Invalid distributed auth token format (must not contain whitespace or control characters)",
    );
  }
  return resolved;
}

function sha256Buffer(value) {
  return createHash("sha256").update(String(value)).digest();
}

export function verifyBearerToken(authHeader, expectedToken) {
  if (!expectedToken) return true;
  if (typeof authHeader !== "string") return false;
  const match = authHeader.match(/^Bearer\s+(.+)$/i);
  if (!match) return false;
  const provided = match[1].trim();
  if (!provided) return false;
  return timingSafeEqual(sha256Buffer(provided), sha256Buffer(expectedToken));
}

function parseCgroupV2CpuMax(filePath) {
  if (!existsSync(filePath)) return null;
  const [quotaRaw, periodRaw] = readFileSync(filePath, "utf8").trim().split(/\s+/);
  if (!quotaRaw || quotaRaw === "max") return null;
  const quota = Number(quotaRaw);
  const period = Number(periodRaw || 100000);
  if (Number.isFinite(quota) && quota > 0 && Number.isFinite(period) && period > 0) {
    return quota / period;
  }
  return null;
}

function parseCgroupV1CpuQuota(quotaPath, periodPath) {
  if (!existsSync(quotaPath) || !existsSync(periodPath)) return null;
  const quota = Number(readFileSync(quotaPath, "utf8").trim());
  const period = Number(readFileSync(periodPath, "utf8").trim());
  if (Number.isFinite(quota) && quota > 0 && Number.isFinite(period) && period > 0) {
    return quota / period;
  }
  return null;
}

function collectAncestorDirs(rootDir, relPath) {
  const dirs = [];
  const cleanRel = String(relPath || "").replace(/^\/+/, "");
  const parts = cleanRel ? cleanRel.split("/").filter(Boolean) : [];
  for (let i = parts.length; i >= 0; i--) {
    dirs.push(i === 0 ? rootDir : path.join(rootDir, ...parts.slice(0, i)));
  }
  return dirs;
}

export function detectEffectiveCpuLimit({
  hostCpus = typeof os.availableParallelism === "function" ? os.availableParallelism() : os.cpus().length,
  procCgroupPath = "/proc/self/cgroup",
  cgroupRoot = "/sys/fs/cgroup",
  cgroupV2Path = null,
  cgroupV1QuotaPath = null,
  cgroupV1PeriodPath = null,
} = {}) {
  const safeHostCpus = Math.max(1, normalizePositiveInt(hostCpus, 1));
  let minQuotaCpus = Infinity;
  try {
    if (cgroupV2Path) {
      const q = parseCgroupV2CpuMax(cgroupV2Path);
      if (q !== null) minQuotaCpus = Math.min(minQuotaCpus, q);
    } else if (cgroupV1QuotaPath && cgroupV1PeriodPath) {
      const q = parseCgroupV1CpuQuota(cgroupV1QuotaPath, cgroupV1PeriodPath);
      if (q !== null) minQuotaCpus = Math.min(minQuotaCpus, q);
    } else {
      let v2Rel = "";
      let v1CpuRel = null;
      let v1CpuControllers = null;
      if (existsSync(procCgroupPath)) {
        const lines = readFileSync(procCgroupPath, "utf8").split(/\r?\n/);
        for (const line of lines) {
          const parts = line.split(":");
          if (parts.length < 3) continue;
          const [id, controllers, rel] = parts;
          if (id === "0" && controllers === "") {
            v2Rel = rel;
          } else if (controllers.split(",").includes("cpu")) {
            v1CpuRel = rel;
            v1CpuControllers = controllers;
          }
        }
      }
      for (const dir of collectAncestorDirs(cgroupRoot, v2Rel)) {
        const q = parseCgroupV2CpuMax(path.join(dir, "cpu.max"));
        if (q !== null) minQuotaCpus = Math.min(minQuotaCpus, q);
      }
      if (minQuotaCpus === Infinity) {
        const v1MountNames = new Set(
          [v1CpuControllers, "cpu", "cpu,cpuacct", "cpuacct,cpu"].filter(Boolean),
        );
        for (const mountName of v1MountNames) {
          const v1Root = path.join(cgroupRoot, mountName);
          if (!existsSync(v1Root)) continue;
          for (const dir of collectAncestorDirs(v1Root, v1CpuRel ?? "")) {
            const q = parseCgroupV1CpuQuota(
              path.join(dir, "cpu.cfs_quota_us"),
              path.join(dir, "cpu.cfs_period_us"),
            );
            if (q !== null) minQuotaCpus = Math.min(minQuotaCpus, q);
          }
        }
      }
    }
  } catch {
    // Ignore unreadable cgroup files on non-Linux or restricted environments.
  }
  if (Number.isFinite(minQuotaCpus)) {
    return Math.max(1, Math.min(safeHostCpus, Math.floor(minQuotaCpus)));
  }
  return safeHostCpus;
}

export function resolveWorkerConcurrencyAndThreads({
  requestedThreads,
  requestedConcurrency = 1,
  cpuLimit = detectEffectiveCpuLimit(),
  defaultCap = 4,
} = {}) {
  const safeLimit = Math.max(1, normalizePositiveInt(cpuLimit, 1));
  const desiredConcurrency = normalizePositiveInt(requestedConcurrency, 1);
  const concurrency = Math.max(1, Math.min(desiredConcurrency, safeLimit));
  const perSlotCap = Math.max(1, Math.floor(safeLimit / concurrency));
  const parsedRequested =
    requestedThreads !== undefined &&
    requestedThreads !== null &&
    String(requestedThreads).trim() !== ""
      ? normalizePositiveInt(requestedThreads, null)
      : null;
  const threads =
    parsedRequested !== null
      ? Math.max(1, Math.min(parsedRequested, perSlotCap))
      : Math.max(1, Math.min(defaultCap, perSlotCap));
  return { concurrency, threads, cpuLimit: safeLimit };
}

export function resolveWorkerThreads({
  requested,
  cpuLimit = detectEffectiveCpuLimit(),
  defaultCap = 4,
} = {}) {
  return resolveWorkerConcurrencyAndThreads({
    requestedThreads: requested,
    requestedConcurrency: 1,
    cpuLimit,
    defaultCap,
  }).threads;
}

export function atomicWriteJson(filePath, obj) {
  const tmpPath = `${filePath}.${process.pid}.${Date.now()}.${++tmpWriteSeq}.tmp`;
  try {
    writeFileSync(tmpPath, JSON.stringify(obj, null, 2) + "\n", "utf8");
    renameSync(tmpPath, filePath);
  } catch (err) {
    try {
      rmSync(tmpPath, { force: true });
    } catch {
      // Ignore cleanup errors on write failure.
    }
    throw err;
  }
}

/**
 * Splits a generation or final evaluation into independent deterministic tasks
 * while preserving exact fleet-worker.mjs per-game seeds and first-player parity:
 *   seed = baseSeed + oppIdx * gamesPerOpp + gameIdx
 *   first = gameIdx % 2
 *
 * When game ranges within an opponent are split, every slice starts at an even
 * game index so local game index parity matches global game index parity.
 */
export function splitEvaluationIntoTasks({
  stageId,
  decks,
  opponents,
  gamesPerOpp,
  baseSeed,
  bot,
  targetGamesPerTask = 44,
  maxDecksPerTask = 1,
}) {
  if (!Array.isArray(decks) || decks.length === 0) return [];
  if (!Array.isArray(opponents) || opponents.length === 0) return [];
  const safeGamesPerOpp = normalizePositiveInt(gamesPerOpp, 1);
  const safeTarget = normalizePositiveInt(targetGamesPerTask, 44);
  const safeMaxDecks = normalizePositiveInt(maxDecksPerTask, 1);
  const oppCountTotal = opponents.length;
  const gamesPerDeck = oppCountTotal * safeGamesPerOpp;
  const tasks = [];

  const pushTask = ({ deckStart, deckCount, oppStart, oppCount, startGame, taskGamesPerOpp, taskBaseSeed }) => {
    const index = tasks.length;
    tasks.push({
      taskId: `t${index}`,
      index,
      stageId,
      deckStart,
      deckCount,
      oppStart,
      oppCount,
      startGame,
      gamesPerOpp: taskGamesPerOpp,
      expectedGamesPerDeck: oppCount * taskGamesPerOpp,
      totalGames: deckCount * oppCount * taskGamesPerOpp,
      payload: {
        bot,
        baseSeed: taskBaseSeed,
        gamesPerOpp: taskGamesPerOpp,
        decks: decks.slice(deckStart, deckStart + deckCount),
        opponents: opponents.slice(oppStart, oppStart + oppCount),
      },
    });
  };

  if (gamesPerDeck <= safeTarget && safeMaxDecks > 1) {
    const decksPerTask = Math.min(safeMaxDecks, Math.max(1, Math.floor(safeTarget / gamesPerDeck)));
    for (let deckStart = 0; deckStart < decks.length; deckStart += decksPerTask) {
      const deckCount = Math.min(decksPerTask, decks.length - deckStart);
      pushTask({
        deckStart,
        deckCount,
        oppStart: 0,
        oppCount: oppCountTotal,
        startGame: 0,
        taskGamesPerOpp: safeGamesPerOpp,
        taskBaseSeed: baseSeed,
      });
    }
    return tasks;
  }

  if (safeGamesPerOpp <= safeTarget) {
    const oppsPerTask = Math.max(1, Math.min(oppCountTotal, Math.floor(safeTarget / safeGamesPerOpp)));
    for (let deckIdx = 0; deckIdx < decks.length; deckIdx++) {
      for (let oppStart = 0; oppStart < oppCountTotal; oppStart += oppsPerTask) {
        const oppCount = Math.min(oppsPerTask, oppCountTotal - oppStart);
        pushTask({
          deckStart: deckIdx,
          deckCount: 1,
          oppStart,
          oppCount,
          startGame: 0,
          taskGamesPerOpp: safeGamesPerOpp,
          taskBaseSeed: baseSeed + oppStart * safeGamesPerOpp,
        });
      }
    }
    return tasks;
  }

  // Even step guarantees startGame % 2 === 0 so local gameIdx % 2 === global gameIdx % 2.
  const gamesStep = Math.max(2, safeTarget - (safeTarget % 2));
  for (let deckIdx = 0; deckIdx < decks.length; deckIdx++) {
    for (let oppIdx = 0; oppIdx < oppCountTotal; oppIdx++) {
      for (let startGame = 0; startGame < safeGamesPerOpp; startGame += gamesStep) {
        const count = Math.min(gamesStep, safeGamesPerOpp - startGame);
        pushTask({
          deckStart: deckIdx,
          deckCount: 1,
          oppStart: oppIdx,
          oppCount: 1,
          startGame,
          taskGamesPerOpp: count,
          taskBaseSeed: baseSeed + oppIdx * safeGamesPerOpp + startGame,
        });
      }
    }
  }
  return tasks;
}

export function validateAndSanitizeTaskResult(task, rawResults) {
  if (!Array.isArray(rawResults) || rawResults.length !== task.deckCount) {
    return {
      ok: false,
      error: `Expected ${task.deckCount} deck result(s), received ${Array.isArray(rawResults) ? rawResults.length : typeof rawResults}`,
    };
  }
  const clean = [];
  for (let i = 0; i < rawResults.length; i++) {
    const entry = rawResults[i];
    if (!entry || typeof entry !== "object" || Array.isArray(entry)) {
      return { ok: false, error: `Invalid result entry at index ${i}` };
    }
    const { wins, losses, draws, games } = entry;
    if (
      !Number.isInteger(wins) || wins < 0 ||
      !Number.isInteger(losses) || losses < 0 ||
      !Number.isInteger(draws) || draws < 0 ||
      !Number.isInteger(games) || games !== task.expectedGamesPerDeck ||
      wins + losses + draws !== games
    ) {
      return {
        ok: false,
        error: `Invalid game counts at index ${i} (expected ${task.expectedGamesPerDeck} games)`,
      };
    }
    clean.push({ wins, losses, draws, games });
  }
  return { ok: true, results: clean };
}

export function aggregateTaskResults(decks, tasks, completedMap) {
  const totals = decks.map((deck) => ({
    name: deck.name,
    wins: 0,
    losses: 0,
    draws: 0,
    games: 0,
    winRate: 0,
  }));

  for (const task of tasks) {
    const taskResults = completedMap.get(task.taskId);
    if (!taskResults) {
      throw new Error(`Missing completed result for task ${task.taskId}`);
    }
    for (let k = 0; k < task.deckCount; k++) {
      const target = totals[task.deckStart + k];
      const part = taskResults[k];
      target.wins += part.wins;
      target.losses += part.losses;
      target.draws += part.draws;
      target.games += part.games;
    }
  }

  for (const item of totals) {
    item.winRate = item.games > 0 ? Number((item.wins / item.games).toFixed(4)) : 0;
  }

  return { results: totals };
}

export const RETRYABLE_NETWORK_ERROR_CODES = new Set([
  "UND_ERR_SOCKET",
  "UND_ERR_CONNECT_TIMEOUT",
  "UND_ERR_HEADERS_TIMEOUT",
  "UND_ERR_BODY_TIMEOUT",
  "ECONNRESET",
  "ECONNREFUSED",
  "ECONNABORTED",
  "EPIPE",
  "ETIMEDOUT",
  "ERR_STREAM_PREMATURE_CLOSE",
  "ENOTFOUND",
  "EHOSTUNREACH",
  "ENETUNREACH",
]);

export function isRetryableNetworkError(err, seen = new Set()) {
  if (!err || typeof err !== "object" || seen.has(err) || seen.size > 10) return false;
  seen.add(err);
  if (err.name === "AbortError" || err.name === "TimeoutError") return true;
  if (typeof err.code === "string" && RETRYABLE_NETWORK_ERROR_CODES.has(err.code)) {
    return true;
  }
  if (err.cause && isRetryableNetworkError(err.cause, seen)) {
    return true;
  }
  if (Array.isArray(err.errors)) {
    return err.errors.some((nested) => isRetryableNetworkError(nested, seen));
  }
  return false;
}

export function formatErrorDetail(err, { redactToken = "" } = {}) {
  const cause = err?.cause;
  const code = cause?.code || err?.code;
  const message = cause?.message || err?.message || String(err);
  let formatted = code ? `${code}: ${message}` : message;
  if (redactToken) {
    formatted = formatted.replaceAll(redactToken, "[REDACTED]");
  }
  return formatted.replace(/Bearer\s+\S+/gi, "Bearer [REDACTED]");
}
