import test from "node:test";
import assert from "node:assert/strict";
import { existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";

import { OPTIMIZER_VERSION, hashJsonData } from "../src/freshness.mjs";
import { createAppServer } from "../src/server.mjs";
import { runAutoOptimize } from "../sim/auto-optimize.mjs";
import { createDistributedCoordinator } from "../sim/distributed-coordinator.mjs";
import {
  DISTRIBUTED_PROTOCOL_VERSION,
  aggregateTaskResults,
  buildCompatibilityStamp,
  checkWorkerCompatibility,
  computeSimEngineHash,
  detectEffectiveCpuLimit,
  formatErrorDetail,
  resolveAuthToken,
  resolveWorkerConcurrencyAndThreads,
  resolveWorkerThreads,
  splitEvaluationIntoTasks,
  validateAndSanitizeTaskResult,
  validateCoordinatorUrl,
  verifyBearerToken,
} from "../sim/distributed-protocol.mjs";
import { createWarmFleetWorker, runWorkerAgent } from "../sim/worker-agent.mjs";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const APP_ROOT = path.resolve(__dirname, "..");
const CARDS = JSON.parse(readFileSync(path.join(APP_ROOT, "data/cards.json"), "utf8"));
const OPPONENTS = JSON.parse(readFileSync(path.join(APP_ROOT, "sim/opponents-11.json"), "utf8"));
const QUIET_LOGGER = { log() {}, error() {} };

// Synthetic 4-legend collection yielding exactly 2 viable trios:
// 1 Blue + 1 Red + 2 Green legends with 21 Blue + 21 Red main cards ->
// only trios containing both Blue and Red reach >= 40 cards: (B, R, G1) and (B, R, G2).
function buildTwoTrioCollection() {
  const bL = CARDS.filter((c) => c.type === "Legend" && c.color === "Blue")[0];
  const rL = CARDS.filter((c) => c.type === "Legend" && c.color === "Red")[0];
  const gL = CARDS.filter((c) => c.type === "Legend" && c.color === "Green").slice(0, 2);
  const blueMain = CARDS.filter((c) => c.type !== "Legend" && c.color === "Blue").slice(0, 7);
  const redMain = CARDS.filter((c) => c.type !== "Legend" && c.color === "Red").slice(0, 7);
  const counts = { [bL.id]: 1, [rL.id]: 1, [gL[0].id]: 1, [gL[1].id]: 1 };
  for (const c of blueMain) counts[c.id] = 3;
  for (const c of redMain) counts[c.id] = 3;
  return counts;
}

const SYNTHETIC_OPPONENTS = OPPONENTS.slice(0, 3);
const FAST_REAL_SIM_SETTINGS = {
  bot: "medium",
  population: 4,
  generations: 2,
  gamesPerOpp: 2,
  finalGamesPerOpp: 4,
};

async function startTempTracker(t, initialCounts = buildTwoTrioCollection()) {
  const dataDir = mkdtempSync(path.join(os.tmpdir(), "cp-tcg-dist-"));
  writeFileSync(
    path.join(dataDir, "collection.json"),
    JSON.stringify({ updatedAt: new Date().toISOString(), counts: initialCounts }, null, 2),
    "utf8",
  );
  const app = createAppServer({ dataDir, opponents: SYNTHETIC_OPPONENTS });
  await new Promise((resolve) => app.server.listen(0, "127.0.0.1", resolve));
  const baseUrl = `http://127.0.0.1:${app.server.address().port}`;
  const close = async () => {
    await new Promise((resolve) => app.server.close(resolve));
    rmSync(dataDir, { recursive: true, force: true });
  };
  if (t) t.after(close);
  return { ...app, dataDir, baseUrl, close };
}

function stripReportTimestamps(report) {
  const { generatedAt: _g, receivedAt: _r, ...rest } = report;
  return rest;
}

test("task splitter preserves exact seed/parity coverage across deck, opponent, and even game slices", () => {
  const decks = Array.from({ length: 4 }, (_, i) => ({
    name: `Deck#${i}`,
    legends: ["a", "b", "c"],
    main: Array(40).fill("floor_it"),
    sideboard: [],
  }));
  const opps = SYNTHETIC_OPPONENTS; // 3 opponents

  // Case A: multi-deck batching
  const tasksA = splitEvaluationIntoTasks({
    stageId: "case-a",
    decks,
    opponents: opps,
    gamesPerOpp: 2,
    baseSeed: 10000,
    bot: "medium",
    targetGamesPerTask: 12,
    maxDecksPerTask: 2,
  });
  assert.equal(tasksA.length, 2);
  assert.equal(tasksA[0].deckCount, 2);
  assert.equal(tasksA[1].deckStart, 2);

  // Case B: opponent-slice batching (4 decks x 3 opps x 4 games = 48 games; target 8 -> 2 opps + 1 opp per deck = 8 tasks)
  const tasksB = splitEvaluationIntoTasks({
    stageId: "case-b",
    decks,
    opponents: opps,
    gamesPerOpp: 4,
    baseSeed: 20000,
    bot: "medium",
    targetGamesPerTask: 8,
    maxDecksPerTask: 1,
  });
  assert.equal(tasksB.length, 8);
  assert.equal(tasksB[0].payload.baseSeed, 20000);
  assert.equal(tasksB[1].payload.baseSeed, 20000 + 2 * 4);

  // Case C: even-aligned game slices for ODD gamesPerOpp=5 with target=3 -> step=2 (slices 0..1, 2..3, 4)
  const tasksC = splitEvaluationIntoTasks({
    stageId: "case-c",
    decks: decks.slice(0, 1),
    opponents: opps.slice(0, 2),
    gamesPerOpp: 5,
    baseSeed: 90000,
    bot: "medium",
    targetGamesPerTask: 3,
    maxDecksPerTask: 1,
  });
  assert.equal(tasksC.length, 6);
  const seenPairs = new Set();
  for (const task of tasksC) {
    assert.equal(task.startGame % 2, 0, "startGame must always be even to preserve first-player parity");
    for (let g = 0; g < task.gamesPerOpp; g++) {
      const globalGame = task.startGame + g;
      const seed = task.payload.baseSeed + g;
      assert.equal(seed, 90000 + task.oppStart * 5 + globalGame);
      assert.equal(g % 2, globalGame % 2);
      const key = `${task.oppStart}:${globalGame}`;
      assert.equal(seenPairs.has(key), false);
      seenPairs.add(key);
    }
  }
  assert.equal(seenPairs.size, 10);

  // Aggregation + validation checks
  const completed = new Map();
  for (const task of tasksC) {
    const valid = validateAndSanitizeTaskResult(task, [
      { wins: 1, losses: task.expectedGamesPerDeck - 1, draws: 0, games: task.expectedGamesPerDeck },
    ]);
    assert.equal(valid.ok, true);
    completed.set(task.taskId, valid.results);
  }
  assert.equal(
    validateAndSanitizeTaskResult(tasksC[0], [{ wins: 1, losses: 1, draws: 1, games: 2 }]).ok,
    false,
  );
  const agg = aggregateTaskResults(decks.slice(0, 1), tasksC, completed);
  assert.equal(agg.results[0].games, 10);
  assert.equal(agg.results[0].wins, 6);
  assert.equal(agg.results[0].winRate, 0.6);
});

test("cgroup CPU limit detection, thread clamping, bearer auth, and compatibility checks", (t) => {
  const dir = mkdtempSync(path.join(os.tmpdir(), "cp-tcg-cgroup-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));

  const v2File = path.join(dir, "cpu.max");
  writeFileSync(v2File, "250000 100000\n", "utf8");
  assert.equal(detectEffectiveCpuLimit({ hostCpus: 8, cgroupV2Path: v2File }), 2);

  writeFileSync(v2File, "50000 100000\n", "utf8");
  assert.equal(detectEffectiveCpuLimit({ hostCpus: 8, cgroupV2Path: v2File }), 1);

  writeFileSync(v2File, "max 100000\n", "utf8");
  assert.equal(detectEffectiveCpuLimit({ hostCpus: 6, cgroupV2Path: v2File }), 6);

  // Nested systemd/container cgroup v2 path via /proc/self/cgroup
  const cgRoot = path.join(dir, "cgroup");
  const svcDir = path.join(cgRoot, "system.slice", "worker.service");
  mkdirSync(svcDir, { recursive: true });
  writeFileSync(path.join(cgRoot, "cpu.max"), "max 100000\n", "utf8");
  writeFileSync(path.join(svcDir, "cpu.max"), "300000 100000\n", "utf8");
  const procCg = path.join(dir, "proc-cgroup");
  writeFileSync(procCg, "0::/system.slice/worker.service\n", "utf8");
  assert.equal(detectEffectiveCpuLimit({ hostCpus: 8, procCgroupPath: procCg, cgroupRoot: cgRoot }), 3);

  // cgroup v1 cpu,cpuacct mount without a /cpu symlink
  const v1Root = path.join(dir, "cgroup-v1");
  const v1Svc = path.join(v1Root, "cpu,cpuacct", "kubepods", "pod1");
  mkdirSync(v1Svc, { recursive: true });
  writeFileSync(path.join(v1Svc, "cpu.cfs_quota_us"), "200000\n", "utf8");
  writeFileSync(path.join(v1Svc, "cpu.cfs_period_us"), "100000\n", "utf8");
  const procCgV1 = path.join(dir, "proc-cgroup-v1");
  writeFileSync(procCgV1, "3:cpu,cpuacct:/kubepods/pod1\n", "utf8");
  assert.equal(detectEffectiveCpuLimit({ hostCpus: 8, procCgroupPath: procCgV1, cgroupRoot: v1Root }), 2);

  // Coordinator URL transport guard: non-loopback HTTP fails closed unless explicitly opted in
  assert.equal(validateCoordinatorUrl("http://127.0.0.1:3100/"), "http://127.0.0.1:3100");
  assert.equal(validateCoordinatorUrl("http://127.0.0.2:3100/"), "http://127.0.0.2:3100");
  assert.equal(validateCoordinatorUrl("http://[::ffff:127.0.0.1]:3100/"), "http://[::ffff:127.0.0.1]:3100");
  assert.equal(validateCoordinatorUrl("https://coordinator.example:3100"), "https://coordinator.example:3100");
  assert.throws(
    () => validateCoordinatorUrl("http://coordinator.example:3100"),
    /Refusing to send bearer token over cleartext HTTP/,
  );
  assert.equal(
    validateCoordinatorUrl("http://coordinator.example:3100", { allowInsecureHttp: true }),
    "http://coordinator.example:3100",
  );

  assert.equal(resolveWorkerThreads({ requested: 8, cpuLimit: 2 }), 2);
  assert.equal(resolveWorkerThreads({ requested: undefined, cpuLimit: 3, defaultCap: 4 }), 3);
  assert.equal(resolveWorkerThreads({ requested: undefined, cpuLimit: 16, defaultCap: 4 }), 4);

  // Process-wide CPU budget across concurrency slots: concurrency * threads <= cpuLimit
  const budgeted = resolveWorkerConcurrencyAndThreads({
    requestedThreads: 2,
    requestedConcurrency: 3,
    cpuLimit: 2,
  });
  assert.equal(budgeted.concurrency * budgeted.threads <= 2, true);
  assert.equal(budgeted.concurrency, 2);
  assert.equal(budgeted.threads, 1);

  const tokenFile = path.join(dir, "token.txt");
  writeFileSync(tokenFile, "super-secret-token\n", "utf8");
  const token = resolveAuthToken({ tokenFile, env: {} });
  assert.equal(token, "super-secret-token");
  assert.equal(verifyBearerToken("Bearer super-secret-token", token), true);
  assert.equal(verifyBearerToken("Bearer wrong-token", token), false);
  assert.equal(verifyBearerToken("Basic abc", token), false);

  // Malformed multiline token rejected without echoing secret; error formatter redacts tokens
  assert.throws(
    () => resolveAuthToken({ token: "secret-line1\nsecret-line2", env: {} }),
    (err) => !String(err.message).includes("secret-line1") && /Invalid distributed auth token/.test(err.message),
  );
  const redacted = formatErrorDetail(new Error("Auth Bearer super-secret-token failed"), {
    redactToken: "super-secret-token",
  });
  assert.equal(redacted.includes("super-secret-token"), false);

  const expected = buildCompatibilityStamp({
    protocolVersion: DISTRIBUTED_PROTOCOL_VERSION,
    optimizerVersion: OPTIMIZER_VERSION,
    simEngineHash: computeSimEngineHash(),
    cardsHash: hashJsonData(CARDS),
    opponentsHash: hashJsonData(SYNTHETIC_OPPONENTS),
  });
  assert.equal(checkWorkerCompatibility(expected, expected).compatible, true);
  const bad = checkWorkerCompatibility(expected, { ...expected, simEngineHash: "deadbeef" });
  assert.equal(bad.compatible, false);
  assert.equal(bad.mismatches[0].field, "simEngineHash");

  // Non-loopback bind without authToken must always fail closed
  assert.throws(
    () =>
      createDistributedCoordinator({
        host: "0.0.0.0",
        port: 0,
        authToken: "",
        checkpointPath: null,
        compatibility: expected,
        logger: QUIET_LOGGER,
      }),
    /Refusing to bind distributed coordinator/,
  );
});

test("real multi-worker distributed run is bit-for-bit equivalent to local mode and only coordinator publishes", async (t) => {
  const localTracker = await startTempTracker(t);
  const distTracker = await startTempTracker(t);

  // Track every POST /api/results on distTracker to confirm only coordinator publishes
  let publishCount = 0;
  const origListeners = distTracker.server.listeners("request");
  distTracker.server.removeAllListeners("request");
  distTracker.server.on("request", (req, res) => {
    if (req.method === "POST" && req.url === "/api/results") publishCount++;
    for (const fn of origListeners) fn.call(distTracker.server, req, res);
  });

  // 1. Run local baseline with real fleet-worker.mjs
  const localRun = await runAutoOptimize({
    trackerUrl: localTracker.baseUrl,
    opponents: SYNTHETIC_OPPONENTS,
    simSettings: FAST_REAL_SIM_SETTINGS,
    threads: 2,
    force: true,
    distributed: false,
    logger: QUIET_LOGGER,
  });
  assert.equal(localRun.action, "updated");
  assert.equal(localRun.status, "ok");

  // 2. Run distributed with 2 real pull workers using Bearer auth and split batches
  const authToken = "test-shared-secret-123";
  const workersAbort = new AbortController();
  const workerPromises = [];

  const distRun = await runAutoOptimize({
    trackerUrl: distTracker.baseUrl,
    opponents: SYNTHETIC_OPPONENTS,
    simSettings: FAST_REAL_SIM_SETTINGS,
    force: true,
    logger: QUIET_LOGGER,
    distributed: {
      host: "127.0.0.1",
      port: 0,
      authToken,
      targetGamesPerTask: 4, // splits opponent & game batches across workers
      leaseTtlMs: 30000,
      pollIntervalMs: 50,
      localFallbackDelayMs: 0,
      checkpointPath: path.join(distTracker.dataDir, "optimizer-checkpoint.json"),
    },
    onCoordinatorReady(coordinator, info) {
      for (let i = 1; i <= 2; i++) {
        workerPromises.push(
          runWorkerAgent({
            coordinatorUrl: info.url,
            authToken,
            workerId: `real-worker-${i}`,
            threads: 1,
            pollIntervalMs: 30,
            maxPollIntervalMs: 100,
            opponents: SYNTHETIC_OPPONENTS,
            logger: QUIET_LOGGER,
            signal: workersAbort.signal,
          }),
        );
      }
      t.after(() => workersAbort.abort());
    },
  });

  workersAbort.abort();
  const workerStats = await Promise.all(workerPromises);

  assert.equal(distRun.action, "updated");
  assert.equal(distRun.status, "ok");
  assert.equal(publishCount, 1);

  // Both real workers must have completed work
  assert.ok(workerStats[0].tasksCompleted > 0, "worker 1 should complete tasks");
  assert.ok(workerStats[1].tasksCompleted > 0, "worker 2 should complete tasks");

  // Checkpoint is cleaned up after successful publish
  assert.equal(existsSync(path.join(distTracker.dataDir, "optimizer-checkpoint.json")), false);

  // Exact deterministic equivalence with local mode
  assert.deepEqual(stripReportTimestamps(distRun.report), stripReportTimestamps(localRun.report));
});

test("handles worker loss (lease expiry retry), late/duplicate results, auth rejection, and version mismatch", async (t) => {
  const tracker = await startTempTracker(t);
  const authToken = "lease-test-token";

  const compatibility = buildCompatibilityStamp({
    protocolVersion: DISTRIBUTED_PROTOCOL_VERSION,
    optimizerVersion: OPTIMIZER_VERSION,
    simEngineHash: computeSimEngineHash(),
    cardsHash: hashJsonData(CARDS),
    opponentsHash: hashJsonData(SYNTHETIC_OPPONENTS),
  });

  const coordinator = createDistributedCoordinator({
    host: "127.0.0.1",
    port: 0,
    authToken,
    compatibility,
    checkpointPath: null,
    targetGamesPerTask: 6, // 2 decks x 3 opps x 2 games = 12 games -> 2 tasks (t0, t1)
    maxDecksPerTask: 1,
    leaseTtlMs: 350,
    heartbeatIntervalMs: 100,
    pollIntervalMs: 40,
    localFallbackDelayMs: 0,
    logger: QUIET_LOGGER,
  });
  const info = await coordinator.start();
  t.after(() => coordinator.close());
  const warmRunner = createWarmFleetWorker({ threads: 1 });
  t.after(() => warmRunner.close());

  // 1. Auth rejection (401)
  const unauthRes = await fetch(`${info.url}/api/distributed/status`);
  assert.equal(unauthRes.status, 401);
  const badAuthRes = await fetch(`${info.url}/api/distributed/claim`, {
    method: "POST",
    headers: { "Content-Type": "application/json", Authorization: "Bearer wrong" },
    body: JSON.stringify({ workerId: "bad-auth", compatibility }),
  });
  assert.equal(badAuthRes.status, 401);

  // 2. Version mismatch rejection (409 VERSION_MISMATCH)
  const mismatchRes = await fetch(`${info.url}/api/distributed/claim`, {
    method: "POST",
    headers: { "Content-Type": "application/json", Authorization: `Bearer ${authToken}` },
    body: JSON.stringify({
      workerId: "outdated-worker",
      compatibility: { ...compatibility, simEngineHash: "0".repeat(64) },
    }),
  });
  assert.equal(mismatchRes.status, 409);
  assert.equal((await mismatchRes.json()).code, "VERSION_MISMATCH");

  // 3. Start an optimization run and simulate:
  //    - Worker A claims a task and disappears (dies without heartbeating) -> lease expires
  //    - Worker B (real worker) reclaims and completes the task (and the rest of the run)
  //    - Late result from Worker A's expired lease is rejected (409)
  //    - Duplicate submission for an already-completed lease is handled idempotently (200 duplicate:true)
  const runPromise = runAutoOptimize({
    trackerUrl: tracker.baseUrl,
    opponents: SYNTHETIC_OPPONENTS,
    simSettings: { bot: "medium", population: 2, generations: 1, gamesPerOpp: 2, finalGamesPerOpp: 2 },
    force: true,
    coordinator,
    logger: QUIET_LOGGER,
  });

  // Wait for stage to become active and claim 1 task as "doomed-worker"
  let doomedTask = null;
  for (let i = 0; i < 40 && !doomedTask; i++) {
    const claimRes = await fetch(`${info.url}/api/distributed/claim`, {
      method: "POST",
      headers: { "Content-Type": "application/json", Authorization: `Bearer ${authToken}` },
      body: JSON.stringify({ workerId: "doomed-worker", compatibility }),
    });
    const claimBody = await claimRes.json();
    if (claimBody.task) doomedTask = claimBody.task;
    else await new Promise((r) => setTimeout(r, 25));
  }
  assert.ok(doomedTask, "doomed-worker should have claimed a task");

  // Claim the second task (t1) with a holder worker and keep it alive via heartbeat so:
  // 1) t0 is the ONLY pending task when doomed-worker's lease expires (reclaim deterministically gets t0)
  // 2) the stage remains active while we test duplicate + late submissions for t0
  const holdClaimRes = await fetch(`${info.url}/api/distributed/claim`, {
    method: "POST",
    headers: { "Content-Type": "application/json", Authorization: `Bearer ${authToken}` },
    body: JSON.stringify({ workerId: "holder-worker", compatibility }),
  });
  const heldTask = (await holdClaimRes.json()).task;
  assert.ok(heldTask && heldTask.taskId !== doomedTask.taskId);

  const holderHb = setInterval(() => {
    void fetch(`${info.url}/api/distributed/heartbeat`, {
      method: "POST",
      headers: { "Content-Type": "application/json", Authorization: `Bearer ${authToken}` },
      body: JSON.stringify({
        workerId: "holder-worker",
        runId: heldTask.runId,
        stageId: heldTask.stageId,
        taskId: heldTask.taskId,
        leaseId: heldTask.leaseId,
        compatibility,
      }),
    }).catch(() => {});
  }, 120);
  t.after(() => clearInterval(holderHb));

  // Compute valid result for doomedTask so we can try submitting it LATE after lease expires and after reassignment
  const staleResult = await warmRunner.run(doomedTask.payload);

  // Wait past leaseTtlMs so the coordinator expires doomedTask's lease (while heldTask stays leased)
  await new Promise((r) => setTimeout(r, 500));

  // Verify doomed-worker's late result is rejected (expired lease)
  const lateBeforeReclaim = await fetch(`${info.url}/api/distributed/result`, {
    method: "POST",
    headers: { "Content-Type": "application/json", Authorization: `Bearer ${authToken}` },
    body: JSON.stringify({
      workerId: "doomed-worker",
      runId: doomedTask.runId,
      stageId: doomedTask.stageId,
      taskId: doomedTask.taskId,
      leaseId: doomedTask.leaseId,
      compatibility,
      result: { results: staleResult.results },
    }),
  });
  assert.equal(lateBeforeReclaim.status, 409);

  // Claim the EXACT requeued task as healthy-worker-1, submit it TWICE (duplicate check) + submit doomed-worker's stale lease AFTER reassignment
  const reclaimRes = await fetch(`${info.url}/api/distributed/claim`, {
    method: "POST",
    headers: { "Content-Type": "application/json", Authorization: `Bearer ${authToken}` },
    body: JSON.stringify({ workerId: "healthy-worker-1", compatibility }),
  });
  const reclaimedTask = (await reclaimRes.json()).task;
  assert.ok(reclaimedTask);
  assert.equal(reclaimedTask.taskId, doomedTask.taskId, "reclaimed task must be the exact expired task");
  assert.notEqual(reclaimedTask.leaseId, doomedTask.leaseId);

  // Submitting doomed-worker's old lease while healthy-worker-1 holds the new lease must be rejected
  const lateDuringReassign = await fetch(`${info.url}/api/distributed/result`, {
    method: "POST",
    headers: { "Content-Type": "application/json", Authorization: `Bearer ${authToken}` },
    body: JSON.stringify({
      workerId: "doomed-worker",
      runId: doomedTask.runId,
      stageId: doomedTask.stageId,
      taskId: doomedTask.taskId,
      leaseId: doomedTask.leaseId,
      compatibility,
      result: { results: staleResult.results },
    }),
  });
  assert.equal(lateDuringReassign.status, 409);

  const reclaimedOut = await warmRunner.run(reclaimedTask.payload);

  const submit1 = await fetch(`${info.url}/api/distributed/result`, {
    method: "POST",
    headers: { "Content-Type": "application/json", Authorization: `Bearer ${authToken}` },
    body: JSON.stringify({
      workerId: "healthy-worker-1",
      runId: reclaimedTask.runId,
      stageId: reclaimedTask.stageId,
      taskId: reclaimedTask.taskId,
      leaseId: reclaimedTask.leaseId,
      compatibility,
      result: { results: reclaimedOut.results },
    }),
  });
  assert.equal(submit1.status, 200);
  assert.equal((await submit1.json()).duplicate, false);

  // Duplicate retry with same leaseId -> idempotent 200 duplicate:true
  const submitDup = await fetch(`${info.url}/api/distributed/result`, {
    method: "POST",
    headers: { "Content-Type": "application/json", Authorization: `Bearer ${authToken}` },
    body: JSON.stringify({
      workerId: "healthy-worker-1",
      runId: reclaimedTask.runId,
      stageId: reclaimedTask.stageId,
      taskId: reclaimedTask.taskId,
      leaseId: reclaimedTask.leaseId,
      compatibility,
      result: { results: reclaimedOut.results },
    }),
  });
  assert.equal(submitDup.status, 200);
  assert.equal((await submitDup.json()).duplicate, true);

  // Late result from doomed-worker's expired lease after completion -> 409 DUPLICATE_OR_LATE_RESULT
  const lateAfterComplete = await fetch(`${info.url}/api/distributed/result`, {
    method: "POST",
    headers: { "Content-Type": "application/json", Authorization: `Bearer ${authToken}` },
    body: JSON.stringify({
      workerId: "doomed-worker",
      runId: doomedTask.runId,
      stageId: doomedTask.stageId,
      taskId: doomedTask.taskId,
      leaseId: doomedTask.leaseId,
      compatibility,
      result: { results: staleResult.results },
    }),
  });
  assert.equal(lateAfterComplete.status, 409);
  assert.equal((await lateAfterComplete.json()).code, "DUPLICATE_OR_LATE_RESULT");

  // Release heldTask cleanly so healthy-worker-2 finishes the rest of the run
  clearInterval(holderHb);
  await fetch(`${info.url}/api/distributed/fail`, {
    method: "POST",
    headers: { "Content-Type": "application/json", Authorization: `Bearer ${authToken}` },
    body: JSON.stringify({
      workerId: "holder-worker",
      runId: heldTask.runId,
      stageId: heldTask.stageId,
      taskId: heldTask.taskId,
      leaseId: heldTask.leaseId,
      compatibility,
      retryable: true,
      error: "releasing held test task",
    }),
  });

  // Start a real worker to finish the rest of the run
  const workerAbort = new AbortController();
  const workerPromise = runWorkerAgent({
    coordinatorUrl: info.url,
    authToken,
    workerId: "healthy-worker-2",
    threads: 2,
    pollIntervalMs: 30,
    maxPollIntervalMs: 80,
    opponents: SYNTHETIC_OPPONENTS,
    logger: QUIET_LOGGER,
    signal: workerAbort.signal,
  });

  const distResult = await runPromise;
  workerAbort.abort();
  await workerPromise;

  assert.equal(distResult.action, "updated");
  assert.equal(distResult.status, "ok");

  const counters = coordinator.getCounters();
  assert.ok(counters.expiredLeases >= 1);
  assert.ok(counters.duplicateResults >= 1);
  assert.ok(counters.lateOrRejectedResults >= 1);
  assert.ok(counters.versionMismatches >= 1);
  assert.ok(counters.authFailures >= 2);

  // Verify exact equivalence against local baseline
  const baselineTracker = await startTempTracker(t);
  const localBaseline = await runAutoOptimize({
    trackerUrl: baselineTracker.baseUrl,
    opponents: SYNTHETIC_OPPONENTS,
    simSettings: { bot: "medium", population: 2, generations: 1, gamesPerOpp: 2, finalGamesPerOpp: 2 },
    threads: 1,
    force: true,
    distributed: false,
    logger: QUIET_LOGGER,
  });
  assert.deepEqual(stripReportTimestamps(distResult.report), stripReportTimestamps(localBaseline.report));
});

test("resumes cleanly from durable checkpoint after coordinator restart and matches uninterrupted local run", async (t) => {
  const localTracker = await startTempTracker(t);
  const resumeTracker = await startTempTracker(t);
  const checkpointPath = path.join(resumeTracker.dataDir, "optimizer-checkpoint.json");
  const authToken = "ckpt-token";

  const localRun = await runAutoOptimize({
    trackerUrl: localTracker.baseUrl,
    opponents: SYNTHETIC_OPPONENTS,
    simSettings: FAST_REAL_SIM_SETTINGS,
    threads: 2,
    force: true,
    distributed: false,
    logger: QUIET_LOGGER,
  });

  // Run 1: abort coordinator partway through (after several tasks complete and checkpoint is written)
  const run1Abort = new AbortController();
  const worker1Abort = new AbortController();
  let worker1Promise = null;
  let tasksBeforeCrash = 0;
  const warm1 = createWarmFleetWorker({ threads: 1 });
  t.after(() => warm1.close());

  await assert.rejects(
    runAutoOptimize({
      trackerUrl: resumeTracker.baseUrl,
      opponents: SYNTHETIC_OPPONENTS,
      simSettings: FAST_REAL_SIM_SETTINGS,
      force: true,
      logger: QUIET_LOGGER,
      signal: run1Abort.signal,
      distributed: {
        host: "127.0.0.1",
        port: 0,
        authToken,
        targetGamesPerTask: 4,
        pollIntervalMs: 30,
        checkpointPath,
        checkpointIntervalMs: 0, // flush checkpoint after every completed task
        localFallbackDelayMs: 0,
      },
      onCoordinatorReady(_coordinator, info) {
        worker1Promise = runWorkerAgent({
          coordinatorUrl: info.url,
          authToken,
          workerId: "ckpt-worker-1",
          threads: 1,
          pollIntervalMs: 25,
          maxPollIntervalMs: 60,
          opponents: SYNTHETIC_OPPONENTS,
          logger: QUIET_LOGGER,
          signal: worker1Abort.signal,
          async executeTask(payload, execOpts) {
            const out = await warm1.run(payload, execOpts);
            tasksBeforeCrash++;
            if (tasksBeforeCrash >= 5) {
              // Give the coordinator a tick to record the 5th task & flush checkpoint, then crash it
              setTimeout(() => run1Abort.abort(), 60);
            }
            return out;
          },
        });
      },
    }),
    /cancelled \(coordinator_closed\)|Optimization aborted/,
  );
  worker1Abort.abort();
  await worker1Promise;

  assert.equal(existsSync(checkpointPath), true, "durable checkpoint must exist after coordinator crash");
  const savedCheckpoint = JSON.parse(readFileSync(checkpointPath, "utf8"));
  assert.equal(savedCheckpoint.checkpointVersion, 1);
  assert.equal(savedCheckpoint.compatibility.simEngineHash, computeSimEngineHash());

  // Record restored tasks from the saved checkpoint to prove Run 2 never re-executes them
  const restoredKeys = new Set(
    Object.keys(savedCheckpoint.currentStage?.completedTasks || {}).map(
      (tid) => `${savedCheckpoint.currentStage.stageId}:${tid}`,
    ),
  );
  const completedStageKeysBeforeCrash = new Set();
  for (let ti = 0; ti < savedCheckpoint.trioIndex; ti++) {
    for (let g = 0; g < FAST_REAL_SIM_SETTINGS.generations; g++) {
      completedStageKeysBeforeCrash.add(`evolve:t${ti}:g${g}`);
    }
  }
  for (let g = 0; g < (savedCheckpoint.generation || 0); g++) {
    completedStageKeysBeforeCrash.add(`evolve:t${savedCheckpoint.trioIndex}:g${g}`);
  }
  assert.ok(
    restoredKeys.size > 0 || completedStageKeysBeforeCrash.size > 0,
    "checkpoint must contain completed work before restart",
  );

  // Run 2: fresh coordinator loads checkpoint, skips restored work, and produces exact same report
  const worker2Abort = new AbortController();
  let worker2Promise = null;
  const reexecutedRestored = [];
  const warm2 = createWarmFleetWorker({ threads: 2 });
  t.after(() => warm2.close());

  const resumedRun = await runAutoOptimize({
    trackerUrl: resumeTracker.baseUrl,
    opponents: SYNTHETIC_OPPONENTS,
    simSettings: FAST_REAL_SIM_SETTINGS,
    force: true,
    logger: QUIET_LOGGER,
    distributed: {
      host: "127.0.0.1",
      port: 0,
      authToken,
      targetGamesPerTask: 4,
      pollIntervalMs: 30,
      checkpointPath,
      checkpointIntervalMs: 0,
      localFallbackDelayMs: 0,
    },
    onCoordinatorReady(_coordinator, info) {
      worker2Promise = runWorkerAgent({
        coordinatorUrl: info.url,
        authToken,
        workerId: "ckpt-worker-2",
        threads: 2,
        pollIntervalMs: 25,
        maxPollIntervalMs: 60,
        opponents: SYNTHETIC_OPPONENTS,
        logger: QUIET_LOGGER,
        signal: worker2Abort.signal,
        executeTask(payload, execOpts) {
          const key = `${execOpts.task.stageId}:${execOpts.task.taskId}`;
          if (restoredKeys.has(key) || completedStageKeysBeforeCrash.has(execOpts.task.stageId)) {
            reexecutedRestored.push(key);
          }
          return warm2.run(payload, execOpts);
        },
      });
    },
  });
  worker2Abort.abort();
  const worker2Stats = await worker2Promise;

  assert.equal(resumedRun.action, "updated");
  assert.equal(existsSync(checkpointPath), false, "checkpoint must be removed after publish");
  assert.deepEqual(reexecutedRestored, [], "restored checkpoint work must not be re-executed");
  assert.ok(tasksBeforeCrash >= 5);
  assert.ok(worker2Stats.tasksCompleted > 0);
  assert.deepEqual(stripReportTimestamps(resumedRun.report), stripReportTimestamps(localRun.report));
});

test("checkpoint rejects engine mismatch, missing finalists, and checkpoint write failures reject stage cleanly", async (t) => {
  const dir = mkdtempSync(path.join(os.tmpdir(), "cp-tcg-ckpt-guard-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  const checkpointPath = path.join(dir, "checkpoint.json");
  const compatibility = buildCompatibilityStamp({
    protocolVersion: DISTRIBUTED_PROTOCOL_VERSION,
    optimizerVersion: OPTIMIZER_VERSION,
    simEngineHash: computeSimEngineHash(),
    cardsHash: hashJsonData(CARDS),
    opponentsHash: hashJsonData(SYNTHETIC_OPPONENTS),
  });

  const coord = createDistributedCoordinator({
    host: "127.0.0.1",
    port: 0,
    authToken: "guard-tok",
    compatibility,
    checkpointPath,
    localFallbackDelayMs: 0,
    logger: QUIET_LOGGER,
  });

  const trios = [
    {
      id: "T0",
      legends: [
        "alt_cunningham_soulkiller_architect",
        "evelyn_parker_beautiful_enigma",
        "jackie_welles_pour_one_out_for_me",
      ],
      pool: Object.fromEntries(
        CARDS.filter((c) => c.type !== "Legend" && c.color === "Blue")
          .slice(0, 14)
          .map((c) => [c.id, 3]),
      ),
    },
  ];
  const simSettings = { bot: "medium", population: 2, generations: 1, gamesPerOpp: 2, finalGamesPerOpp: 2 };
  const baseMeta = {
    fingerprint: "fp1",
    collectionHash: "a".repeat(64),
    optimizerVersion: OPTIMIZER_VERSION,
    cardsHash: compatibility.cardsHash,
    opponentsHash: compatibility.opponentsHash,
    simSettings,
  };

  // 1. Mismatched simEngineHash in checkpoint is discarded
  coord.saveCheckpoint({
    ...baseMeta,
    compatibility: { ...compatibility, simEngineHash: "f".repeat(64) },
    phase: "evolve",
    trioIndex: 0,
    generation: 0,
    rngState: 42,
    population: null,
    candidates: [],
    currentStage: null,
  });
  assert.equal(coord.loadCheckpoint({ ...baseMeta, trios }), null);

  // 2. Final checkpoint with missing finalists (0 instead of 2) is discarded
  coord.saveCheckpoint({
    ...baseMeta,
    phase: "final",
    trioIndex: 1,
    generation: 0,
    rngState: 42,
    population: null,
    candidates: [],
    currentStage: null,
  });
  assert.equal(coord.loadCheckpoint({ ...baseMeta, trios }), null);

  // 3. Checkpoint write failure on final task rejects stage cleanly instead of stalling
  const info = await coord.start();
  t.after(() => coord.close());
  coord.startRun({ fingerprint: "fp1", collectionHash: "a".repeat(64) });
  const dummyDeck = {
    name: "D0",
    legends: trios[0].legends,
    main: Object.keys(trios[0].pool).flatMap((id) => [id, id, id]).slice(0, 40),
    sideboard: [],
  };
  const stagePromise = coord.evaluateStage({
    stageId: "fail-ckpt",
    decks: [dummyDeck],
    opponents: SYNTHETIC_OPPONENTS.slice(0, 1),
    gamesPerOpp: 2,
    baseSeed: 10000,
    bot: "medium",
    onProgressCheckpoint() {
      throw new Error("ENOSPC: simulated disk full");
    },
  });
  const stageRejection = assert.rejects(stagePromise, /Checkpoint persistence failed/);
  const claim = await (
    await fetch(`${info.url}/api/distributed/claim`, {
      method: "POST",
      headers: { "Content-Type": "application/json", Authorization: "Bearer guard-tok" },
      body: JSON.stringify({ workerId: "w-enospc", compatibility }),
    })
  ).json();
  const submitRes = await fetch(`${info.url}/api/distributed/result`, {
    method: "POST",
    headers: { "Content-Type": "application/json", Authorization: "Bearer guard-tok" },
    body: JSON.stringify({
      workerId: "w-enospc",
      runId: claim.task.runId,
      stageId: claim.task.stageId,
      taskId: claim.task.taskId,
      leaseId: claim.task.leaseId,
      compatibility,
      result: { results: [{ wins: 1, losses: 1, draws: 0, games: 2 }] },
    }),
  });
  assert.equal(submitRes.status, 500);
  await stageRejection;
  assert.equal(coord.getCounters().acceptedResults, 0, "failed checkpoint persistence must not count as accepted");

  // 4. Final-task completion receipt survives stage transition for idempotent retry
  const stage2 = coord.evaluateStage({
    stageId: "final-receipt-stage",
    decks: [dummyDeck],
    opponents: SYNTHETIC_OPPONENTS.slice(0, 1),
    gamesPerOpp: 2,
    baseSeed: 10000,
    bot: "medium",
  });
  const claim2 = await (
    await fetch(`${info.url}/api/distributed/claim`, {
      method: "POST",
      headers: { "Content-Type": "application/json", Authorization: "Bearer guard-tok" },
      body: JSON.stringify({ workerId: "w-receipt", compatibility }),
    })
  ).json();
  const payload2 = {
    workerId: "w-receipt",
    runId: claim2.task.runId,
    stageId: claim2.task.stageId,
    taskId: claim2.task.taskId,
    leaseId: claim2.task.leaseId,
    compatibility,
    result: { results: [{ wins: 1, losses: 1, draws: 0, games: 2 }] },
  };
  const firstAck = await fetch(`${info.url}/api/distributed/result`, {
    method: "POST",
    headers: { "Content-Type": "application/json", Authorization: "Bearer guard-tok" },
    body: JSON.stringify(payload2),
  });
  assert.equal(firstAck.status, 200);
  await stage2;

  // Stage is now finished (activeStage === null), yet retrying the final accepted lease succeeds idempotently
  const retryFinalAck = await fetch(`${info.url}/api/distributed/result`, {
    method: "POST",
    headers: { "Content-Type": "application/json", Authorization: "Bearer guard-tok" },
    body: JSON.stringify(payload2),
  });
  assert.equal(retryFinalAck.status, 200);
  assert.equal((await retryFinalAck.json()).duplicate, true);

  // Wrong lease for that completed final task is still rejected with 409
  const wrongLeaseFinal = await fetch(`${info.url}/api/distributed/result`, {
    method: "POST",
    headers: { "Content-Type": "application/json", Authorization: "Bearer guard-tok" },
    body: JSON.stringify({ ...payload2, leaseId: "stale-lease" }),
  });
  assert.equal(wrongLeaseFinal.status, 409);
  assert.equal((await wrongLeaseFinal.json()).code, "DUPLICATE_OR_LATE_RESULT");
});

test("hung worker execution hits taskTimeoutMs and releases task for retry", async (t) => {
  const compatibility = buildCompatibilityStamp({
    protocolVersion: DISTRIBUTED_PROTOCOL_VERSION,
    optimizerVersion: OPTIMIZER_VERSION,
    simEngineHash: computeSimEngineHash(),
    cardsHash: hashJsonData(CARDS),
    opponentsHash: hashJsonData(SYNTHETIC_OPPONENTS),
  });
  const coord = createDistributedCoordinator({
    host: "127.0.0.1",
    port: 0,
    authToken: "timeout-tok",
    compatibility,
    checkpointPath: null,
    leaseTtlMs: 2000,
    heartbeatIntervalMs: 100,
    pollIntervalMs: 30,
    localFallbackDelayMs: 0,
    logger: QUIET_LOGGER,
  });
  const info = await coord.start();
  t.after(() => coord.close());

  coord.startRun({ fingerprint: "fp-timeout", collectionHash: "b".repeat(64) });
  const stagePromise = coord.evaluateStage({
    stageId: "timeout-stage",
    decks: [{ name: "D0", legends: ["a", "b", "c"], main: Array(40).fill("floor_it"), sideboard: [] }],
    opponents: SYNTHETIC_OPPONENTS.slice(0, 1),
    gamesPerOpp: 2,
    baseSeed: 10000,
    bot: "medium",
  });

  let attempts = 0;
  const workerPromise = runWorkerAgent({
    coordinatorUrl: info.url,
    authToken: "timeout-tok",
    workerId: "timeout-worker",
    threads: 1,
    pollIntervalMs: 25,
    maxPollIntervalMs: 50,
    taskTimeoutMs: 250,
    runOnce: true,
    compatibility,
    logger: QUIET_LOGGER,
    executeTask(_payload, { signal }) {
      attempts++;
      if (attempts === 1) {
        // Hang until aborted by taskTimeoutMs
        return new Promise((_resolve, reject) => {
          signal.addEventListener("abort", () => reject(new Error("aborted")), { once: true });
        });
      }
      return Promise.resolve({ results: [{ wins: 1, losses: 1, draws: 0, games: 2 }], seconds: 0.01 });
    },
  });

  const outcome = await stagePromise;
  coord.cancelRun("completed");
  const stats = await workerPromise;

  assert.equal(outcome.cancelled, false);
  assert.equal(outcome.result.results[0].games, 2);
  assert.equal(attempts, 2);
  assert.equal(stats.tasksFailed, 1);
  assert.equal(stats.tasksCompleted, 1);

  // Verify failFast aborts sibling slot even when sibling's concurrent claim returns a task
  let callNum = 0;
  let siblingExecuted = false;
  let secondClaimResolve = null;
  const secondClaimPromise = new Promise((r) => {
    secondClaimResolve = r;
  });
  await assert.rejects(
    runWorkerAgent({
      coordinatorUrl: info.url,
      authToken: "wrong-token",
      workerId: "failfast-worker",
      threads: 1,
      concurrency: 2,
      cpuLimit: 4,
      failFast: true,
      pollIntervalMs: 20,
      compatibility,
      logger: QUIET_LOGGER,
      async fetchImpl(url) {
        if (url.endsWith("/fail")) {
          return new Response(JSON.stringify({ ok: true }), { status: 200 });
        }
        const n = ++callNum;
        if (n === 1) {
          // Wait until slot 2 is also in-flight, then return 401
          await secondClaimPromise;
          return new Response(JSON.stringify({ ok: false, code: "UNAUTHORIZED" }), { status: 401 });
        }
        secondClaimResolve();
        // Yield a tick so slot 1 processes 401 and aborts shared signal before this claim resolves
        await new Promise((r) => setTimeout(r, 25));
        return new Response(
          JSON.stringify({
            ok: true,
            activeRun: true,
            task: {
              runId: "r1",
              stageId: "s1",
              taskId: "t0",
              leaseId: "l1",
              leaseTtlMs: 5000,
              heartbeatIntervalMs: 1000,
              payload: { bot: "medium", baseSeed: 1, gamesPerOpp: 1, decks: [], opponents: [] },
            },
          }),
          { status: 200 },
        );
      },
      executeTask() {
        siblingExecuted = true;
        return Promise.resolve({ results: [] });
      },
    }),
    /HTTP 401/,
  );
  assert.equal(siblingExecuted, false, "sibling slot must not execute task claimed after failFast abort");
});

test("collection change mid-run cancels stale distributed work, invalidates checkpoint, and recomputes fresh collection", async (t) => {
  const tracker = await startTempTracker(t);
  const checkpointPath = path.join(tracker.dataDir, "optimizer-checkpoint.json");
  const authToken = "freshness-token";

  const workerAbort = new AbortController();
  let workerPromise = null;
  let mutated = false;
  const warmFresh = createWarmFleetWorker({ threads: 1 });
  t.after(() => warmFresh.close());

  const run = await runAutoOptimize({
    trackerUrl: tracker.baseUrl,
    opponents: SYNTHETIC_OPPONENTS,
    simSettings: { bot: "medium", population: 2, generations: 2, gamesPerOpp: 2, finalGamesPerOpp: 2 },
    force: true,
    logger: QUIET_LOGGER,
    distributed: {
      host: "127.0.0.1",
      port: 0,
      authToken,
      targetGamesPerTask: 4,
      pollIntervalMs: 25,
      collectionCheckIntervalMs: 50,
      checkpointPath,
      checkpointIntervalMs: 0,
      localFallbackDelayMs: 0,
    },
    onCoordinatorReady(_coordinator, info) {
      workerPromise = runWorkerAgent({
        coordinatorUrl: info.url,
        authToken,
        workerId: "freshness-worker",
        threads: 1,
        pollIntervalMs: 25,
        maxPollIntervalMs: 60,
        opponents: SYNTHETIC_OPPONENTS,
        logger: QUIET_LOGGER,
        signal: workerAbort.signal,
        async executeTask(payload, execOpts) {
          if (!mutated) {
            mutated = true;
            await fetch(`${tracker.baseUrl}/api/card`, {
              method: "POST",
              headers: { "Content-Type": "application/json" },
              body: JSON.stringify({ id: "floor_it", delta: 1 }),
            });
          }
          return warmFresh.run(payload, execOpts);
        },
      });
    },
  });

  workerAbort.abort();
  await workerPromise;

  const latestCol = await (await fetch(`${tracker.baseUrl}/api/collection`)).json();
  const latestRes = await (await fetch(`${tracker.baseUrl}/api/results`)).json();

  assert.equal(run.action, "updated");
  assert.equal(run.attempts, 2);
  assert.equal(run.collectionHash, latestCol.sha256);
  assert.equal(latestRes.freshness.status, "current");
  assert.equal(existsSync(checkpointPath), false);
});

test("distributed mode falls back to embedded local worker when no remote workers connect", async (t) => {
  const localTracker = await startTempTracker(t);
  const fallbackTracker = await startTempTracker(t);

  const settings = { bot: "medium", population: 2, generations: 1, gamesPerOpp: 2, finalGamesPerOpp: 2 };
  const localRun = await runAutoOptimize({
    trackerUrl: localTracker.baseUrl,
    opponents: SYNTHETIC_OPPONENTS,
    simSettings: settings,
    threads: 2,
    force: true,
    distributed: false,
    logger: QUIET_LOGGER,
  });

  let coordRef = null;
  const fallbackRun = await runAutoOptimize({
    trackerUrl: fallbackTracker.baseUrl,
    opponents: SYNTHETIC_OPPONENTS,
    simSettings: settings,
    threads: 2,
    force: true,
    logger: QUIET_LOGGER,
    distributed: {
      host: "127.0.0.1",
      port: 0,
      authToken: "fallback-token",
      checkpointPath: path.join(fallbackTracker.dataDir, "fallback-checkpoint.json"),
      targetGamesPerTask: 6,
      pollIntervalMs: 30,
      localFallbackDelayMs: 120,
    },
    onCoordinatorReady(coordinator) {
      coordRef = coordinator;
    },
  });

  assert.equal(fallbackRun.action, "updated");
  assert.ok(coordRef.getCounters().localFallbackActivations >= 1, "local fallback worker should have activated");
  assert.deepEqual(stripReportTimestamps(fallbackRun.report), stripReportTimestamps(localRun.report));
});
