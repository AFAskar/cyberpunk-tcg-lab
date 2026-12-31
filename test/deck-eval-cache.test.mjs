import test from "node:test";
import assert from "node:assert/strict";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import os from "node:os";
import path from "node:path";

import { createAppServer } from "../src/server.mjs";
import { runAutoOptimize } from "../sim/auto-optimize.mjs";
import { buildDeckEvalCacheKey, createDeckEvalCache } from "../sim/eval-cache.mjs";
import { runWorkerAgent } from "../sim/worker-agent.mjs";

const QUIET_LOGGER = { log() {}, error() {} };
const TINY_SIM_SETTINGS = {
  bot: "medium",
  population: 4,
  generations: 2,
  gamesPerOpp: 1,
  finalGamesPerOpp: 2,
};

function makeDeckAwareWorker() {
  let calls = 0;
  let decksEvaluated = 0;
  async function workerFn(req) {
    calls++;
    decksEvaluated += req.decks.length;
    const games = req.gamesPerOpp * req.opponents.length;
    const results = req.decks.map((deck) => {
      const sum = deck.main.reduce((acc, id) => acc + id.length, 0);
      const wins = sum % (games + 1);
      return {
        name: deck.name,
        wins,
        losses: games - wins,
        draws: 0,
        games,
        winRate: games > 0 ? Number((wins / games).toFixed(4)) : 0,
      };
    });
    return { results };
  }
  workerFn.stats = () => ({ calls, decksEvaluated });
  workerFn.reset = () => {
    calls = 0;
    decksEvaluated = 0;
  };
  return workerFn;
}

test("exact-input cache produces identical results, serves warm re-runs with zero worker calls, and invalidates on engine change", async (t) => {
  const dataDir = mkdtempSync(path.join(os.tmpdir(), "cp-tcg-exact-cache-"));
  const cachePath = path.join(dataDir, "deck-eval-cache.json");
  const app = createAppServer({ dataDir });
  await new Promise((resolve) => app.server.listen(0, "127.0.0.1", resolve));
  const baseUrl = `http://127.0.0.1:${app.server.address().port}`;
  t.after(async () => {
    await new Promise((resolve) => app.server.close(resolve));
    rmSync(dataDir, { recursive: true, force: true });
  });

  const worker = makeDeckAwareWorker();
  const uncached = await runAutoOptimize({
    trackerUrl: baseUrl,
    simSettings: TINY_SIM_SETTINGS,
    workerFn: worker,
    cache: false,
    force: true,
    logger: QUIET_LOGGER,
  });

  worker.reset();
  const cold = await runAutoOptimize({
    trackerUrl: baseUrl,
    simSettings: TINY_SIM_SETTINGS,
    workerFn: worker,
    cachePath,
    simEngineHash: "test-deck-aware-worker",
    force: true,
    logger: QUIET_LOGGER,
  });
  assert.deepEqual(cold.report.champion, uncached.report.champion);
  assert.deepEqual(cold.report.topDecks, uncached.report.topDecks);

  worker.reset();
  const warm = await runAutoOptimize({
    trackerUrl: baseUrl,
    simSettings: TINY_SIM_SETTINGS,
    workerFn: worker,
    cachePath,
    simEngineHash: "test-deck-aware-worker",
    force: true,
    logger: QUIET_LOGGER,
  });
  assert.equal(worker.stats().calls, 0);
  assert.equal(warm.cacheStats.misses, 0);
  assert.deepEqual(warm.report.champion, uncached.report.champion);

  // Adding an off-color Green card leaves Blue+Yellow trio pools unchanged -> 100% cache hit.
  await fetch(`${baseUrl}/api/card`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ id: "maxtac_av", delta: 1 }),
  });
  worker.reset();
  const offColor = await runAutoOptimize({
    trackerUrl: baseUrl,
    simSettings: TINY_SIM_SETTINGS,
    workerFn: worker,
    cachePath,
    simEngineHash: "test-deck-aware-worker",
    logger: QUIET_LOGGER,
  });
  assert.equal(offColor.action, "updated");
  assert.equal(worker.stats().calls, 0);
  assert.equal(offColor.cacheStats.misses, 0);
  assert.deepEqual(offColor.report.champion.main, uncached.report.champion.main);

  // Changing simEngineHash invalidates cached entries.
  worker.reset();
  const invalidated = await runAutoOptimize({
    trackerUrl: baseUrl,
    simSettings: TINY_SIM_SETTINGS,
    workerFn: worker,
    cachePath,
    simEngineHash: "different-engine-hash",
    force: true,
    logger: QUIET_LOGGER,
  });
  assert.ok(worker.stats().decksEvaluated > 0);
  assert.deepEqual(invalidated.report.champion, uncached.report.champion);
});

test("createDeckEvalCache enforces LRU bound and ignores corrupt files", (t) => {
  const dir = mkdtempSync(path.join(os.tmpdir(), "cp-tcg-exact-unit-"));
  const cachePath = path.join(dir, "cache.json");
  t.after(() => rmSync(dir, { recursive: true, force: true }));

  writeFileSync(cachePath, "{corrupt json", "utf8");
  const cache = createDeckEvalCache({ cachePath, maxEntries: 2, logger: QUIET_LOGGER });
  assert.equal(cache.size(), 0);

  const mkKey = (n) =>
    buildDeckEvalCacheKey({
      simEngineHash: "eng",
      cardsHash: "cards",
      opponentsHash: "opps",
      bot: "medium",
      gamesPerOpp: 1,
      baseSeed: 10000,
      deck: { legends: ["l1", "l2", "l3"], main: [`c${n}`], sideboard: [] },
    });

  const [k1, k2, k3] = [mkKey(1), mkKey(2), mkKey(3)];
  assert.equal(cache.set(k1, { wins: 5, losses: 5, draws: 0, games: 9 }, 10), false);
  assert.equal(cache.set(k1, { wins: 6, losses: 4, draws: 0, games: 10 }, 10), true);
  assert.equal(cache.set(k2, { wins: 7, losses: 3, draws: 0, games: 10 }, 10), true);
  assert.equal(cache.get(k1, 10)?.wins, 6);
  assert.equal(cache.set(k3, { wins: 8, losses: 2, draws: 0, games: 10 }, 10), true);
  assert.equal(cache.size(), 2);
  assert.equal(cache.get(k2, 10), null);
  assert.equal(cache.save(), true);

  const reloaded = createDeckEvalCache({ cachePath, maxEntries: 2, logger: QUIET_LOGGER });
  assert.equal(reloaded.size(), 2);
  assert.equal(reloaded.get(k1, 10)?.wins, 6);
  assert.equal(reloaded.get(k3, 10)?.wins, 8);
});

test("distributed mode reuses coordinator cache across unrelated edits with zero worker tasks and matches local output", async (t) => {
  const dataDir = mkdtempSync(path.join(os.tmpdir(), "cp-tcg-dist-cache-"));
  const cachePath = path.join(dataDir, "deck-eval-cache.json");
  const app = createAppServer({ dataDir });
  await new Promise((resolve) => app.server.listen(0, "127.0.0.1", resolve));
  const baseUrl = `http://127.0.0.1:${app.server.address().port}`;
  t.after(async () => {
    await new Promise((resolve) => app.server.close(resolve));
    rmSync(dataDir, { recursive: true, force: true });
  });

  const simSettings = {
    bot: "easy",
    population: 2,
    generations: 2,
    gamesPerOpp: 1,
    finalGamesPerOpp: 1,
  };

  const localRef = await runAutoOptimize({
    trackerUrl: baseUrl,
    simSettings,
    cache: false,
    force: true,
    threads: 2,
    logger: QUIET_LOGGER,
  });

  let workerAbort = null;
  let workerPromise = null;
  const distCold = await runAutoOptimize({
    trackerUrl: baseUrl,
    simSettings,
    cachePath,
    force: true,
    distributed: {
      host: "127.0.0.1",
      port: 0,
      localWorker: false,
      localFallbackDelayMs: 0,
      targetGamesPerTask: 11,
    },
    onCoordinatorReady: async (_coord, info) => {
      workerAbort = new AbortController();
      workerPromise = runWorkerAgent({
        coordinatorUrl: info.url,
        threads: 2,
        pollIntervalMs: 30,
        logger: QUIET_LOGGER,
        signal: workerAbort.signal,
      });
    },
    logger: QUIET_LOGGER,
  });
  workerAbort.abort();
  await workerPromise;

  assert.deepEqual(distCold.report.champion, localRef.report.champion);
  assert.deepEqual(distCold.report.topDecks, localRef.report.topDecks);

  // Add an off-color Green card; distributed run should finish with 0 workers attached!
  await fetch(`${baseUrl}/api/card`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ id: "maxtac_av", delta: 1 }),
  });
  const distWarm = await runAutoOptimize({
    trackerUrl: baseUrl,
    simSettings,
    cachePath,
    distributed: {
      host: "127.0.0.1",
      port: 0,
      localWorker: false,
      localFallbackDelayMs: 0,
      targetGamesPerTask: 11,
    },
    logger: QUIET_LOGGER,
  });
  assert.equal(distWarm.action, "updated");
  assert.equal(distWarm.cacheStats.misses, 0);
  assert.ok(distWarm.cacheStats.hits > 0);
  assert.deepEqual(distWarm.report.champion, localRef.report.champion);
});
