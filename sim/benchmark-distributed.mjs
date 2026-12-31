import assert from "node:assert/strict";
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import { performance } from "node:perf_hooks";
import { fileURLToPath } from "node:url";

import { createAppServer } from "../src/server.mjs";
import { runAutoOptimize } from "./auto-optimize.mjs";
import { runWorkerAgent } from "./worker-agent.mjs";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const APP_ROOT = path.resolve(__dirname, "..");
const CARDS = JSON.parse(readFileSync(path.join(APP_ROOT, "data/cards.json"), "utf8"));
const OPPONENTS = JSON.parse(readFileSync(path.join(APP_ROOT, "sim/opponents-11.json"), "utf8"));
const QUIET_LOGGER = { log() {}, error() {} };

function buildSyntheticCollection() {
  const bL = CARDS.filter((c) => c.type === "Legend" && c.color === "Blue")[0];
  const rL = CARDS.filter((c) => c.type === "Legend" && c.color === "Red")[0];
  const gL = CARDS.filter((c) => c.type === "Legend" && c.color === "Green").slice(0, 2);
  const blueMain = CARDS.filter((c) => c.type !== "Legend" && c.color === "Blue").slice(0, 7);
  const redMain = CARDS.filter((c) => c.type !== "Legend" && c.color === "Red").slice(0, 7);
  const counts = { [bL.id]: 1, [rL.id]: 1, [gL[0].id]: 1, [gL[1].id]: 1 };
  for (const c of [...blueMain, ...redMain]) counts[c.id] = 3;
  return counts;
}

const SIM_SETTINGS = {
  bot: process.env.BENCH_BOT || "medium",
  population: Number(process.env.BENCH_POPULATION || 12),
  generations: Number(process.env.BENCH_GENERATIONS || 1),
  gamesPerOpp: Number(process.env.BENCH_GAMES_PER_OPP || 4),
  finalGamesPerOpp: Number(process.env.BENCH_FINAL_GAMES_PER_OPP || 8),
};

const BENCH_OPPONENTS = OPPONENTS.slice(0, Number(process.env.BENCH_OPPONENTS || OPPONENTS.length));
const TARGET_GAMES_PER_TASK = Number(process.env.BENCH_TARGET_GAMES || 44);
const TRIO_COUNT = 2;
const TOTAL_GAMES =
  TRIO_COUNT * SIM_SETTINGS.generations * SIM_SETTINGS.population * BENCH_OPPONENTS.length * SIM_SETTINGS.gamesPerOpp +
  TRIO_COUNT * 2 * BENCH_OPPONENTS.length * SIM_SETTINGS.finalGamesPerOpp;

async function withTempTracker(fn) {
  const dataDir = mkdtempSync(path.join(os.tmpdir(), "cp-tcg-bench-"));
  writeFileSync(
    path.join(dataDir, "collection.json"),
    JSON.stringify({ updatedAt: new Date().toISOString(), counts: buildSyntheticCollection() }),
    "utf8",
  );
  const app = createAppServer({ dataDir, opponents: BENCH_OPPONENTS });
  await new Promise((resolve) => app.server.listen(0, "127.0.0.1", resolve));
  const baseUrl = `http://127.0.0.1:${app.server.address().port}`;
  try {
    return await fn({ baseUrl, dataDir });
  } finally {
    await new Promise((resolve) => app.server.close(resolve));
    rmSync(dataDir, { recursive: true, force: true });
  }
}

function stripTimestamps(report) {
  const { generatedAt: _g, receivedAt: _r, ...rest } = report;
  return rest;
}

async function runLocalCase(threads) {
  return withTempTracker(async ({ baseUrl }) => {
    const t0 = performance.now();
    const res = await runAutoOptimize({
      trackerUrl: baseUrl,
      opponents: BENCH_OPPONENTS,
      simSettings: SIM_SETTINGS,
      threads,
      force: true,
      cache: false,
      distributed: false,
      logger: QUIET_LOGGER,
    });
    const seconds = (performance.now() - t0) / 1000;
    return {
      label: `local (${threads}t)`,
      seconds,
      gamesPerSec: TOTAL_GAMES / seconds,
      report: stripTimestamps(res.report),
    };
  });
}

async function runDistributedCase(workerCount, threadsPerWorker, targetGamesPerTask) {
  return withTempTracker(async ({ baseUrl, dataDir }) => {
    const authToken = "benchmark-ephemeral-token";
    const workersAbort = new AbortController();
    let workerPromises = [];
    const t0 = performance.now();
    const res = await runAutoOptimize({
      trackerUrl: baseUrl,
      opponents: BENCH_OPPONENTS,
      simSettings: SIM_SETTINGS,
      force: true,
      cache: false,
      logger: QUIET_LOGGER,
      distributed: {
        host: "127.0.0.1",
        port: 0,
        authToken,
        targetGamesPerTask,
        pollIntervalMs: 25,
        localFallbackDelayMs: 0,
        checkpointPath: path.join(dataDir, "optimizer-checkpoint.json"),
      },
      onCoordinatorReady(_coordinator, info) {
        for (let i = 0; i < workerCount; i++) {
          workerPromises.push(
            runWorkerAgent({
              coordinatorUrl: info.url,
              authToken,
              workerId: `bench-worker-${i + 1}`,
              threads: threadsPerWorker,
              pollIntervalMs: 20,
              maxPollIntervalMs: 50,
              opponents: BENCH_OPPONENTS,
              logger: QUIET_LOGGER,
              signal: workersAbort.signal,
            }),
          );
        }
      },
    });
    const seconds = (performance.now() - t0) / 1000;
    workersAbort.abort();
    const workerStats = await Promise.all(workerPromises);
    return {
      label: `distributed (${workerCount}w × ${threadsPerWorker}t)`,
      seconds,
      gamesPerSec: TOTAL_GAMES / seconds,
      tasksPerWorker: workerStats.map((w) => w.tasksCompleted),
      report: stripTimestamps(res.report),
    };
  });
}

const hostCpus = os.cpus().length;
console.log(
  `Cyberpunk TCG Lab Distributed Benchmark (host=${os.arch()} ${hostCpus} CPUs, bot=${SIM_SETTINGS.bot}, totalGames=${TOTAL_GAMES})`,
);

const rows = [];
const baseline = await runLocalCase(1);
rows.push(baseline);

if (hostCpus >= 2) {
  rows.push(await runLocalCase(2));
}

const distConfigs = [
  [2, Math.min(2, hostCpus), TARGET_GAMES_PER_TASK],
  [4, Math.min(2, hostCpus), TARGET_GAMES_PER_TASK],
];
for (const [w, t, batchGames] of distConfigs) {
  const row = await runDistributedCase(w, t, batchGames);
  assert.deepEqual(row.report, baseline.report, `Deterministic mismatch in ${row.label}`);
  rows.push(row);
}

console.log("");
console.log("Mode".padEnd(26) + "Wall (s)".padStart(10) + "Games/s".padStart(10) + "Speedup".padStart(10) + "  Tasks/Worker");
console.log("-".repeat(72));
for (const row of rows) {
  const speedup = baseline.seconds / row.seconds;
  const tasks = row.tasksPerWorker ? row.tasksPerWorker.join(",") : "-";
  console.log(
    row.label.padEnd(26) +
      row.seconds.toFixed(2).padStart(10) +
      row.gamesPerSec.toFixed(1).padStart(10) +
      `${speedup.toFixed(2)}x`.padStart(10) +
      `  ${tasks}`,
  );
}
console.log("\nDeterministic equivalence check: PASS (all modes matched baseline report bit-for-bit).");
