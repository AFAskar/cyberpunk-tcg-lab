import { spawn } from "node:child_process";
import { readFileSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";
import {
  OPTIMIZER_VERSION,
  computeOptimizationFingerprint,
  evaluateResultsFreshness,
  formatDecklist,
  getViableTrios,
  hasViableTrio,
  hashJsonData,
  isValidSimSettings,
  normalizePositiveInt,
  normalizeSimSettings,
} from "../src/freshness.mjs";
import { createDistributedCoordinator } from "./distributed-coordinator.mjs";
import {
  DISTRIBUTED_PROTOCOL_VERSION,
  buildCompatibilityStamp,
} from "./distributed-protocol.mjs";
import {
  buildDeckEvalCacheKey,
  computeFileSha256,
  createDeckEvalCache,
} from "./eval-cache.mjs";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const APP_ROOT = path.resolve(__dirname, "..");
const DEFAULT_CARDS_PATH = path.join(APP_ROOT, "data/cards.json");
const DEFAULT_OPPONENTS_PATH = path.join(__dirname, "opponents-11.json");
const WORKER_PATH = path.join(__dirname, "fleet-worker.mjs");

function computeTrioSeed(trio) {
  const hash = hashJsonData({ legends: trio.legends, pool: trio.pool });
  return parseInt(hash.slice(0, 8), 16) || 1337;
}

function mulberry32(seed) {
  let a = seed >>> 0;
  const next = () => {
    a |= 0;
    a = (a + 0x6d2b79f5) | 0;
    let t = Math.imul(a ^ (a >>> 15), 1 | a);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
  next.getState = () => a >>> 0;
  return next;
}

function expandPool(pool) {
  const arr = [];
  for (const [id, qty] of Object.entries(pool)) {
    for (let i = 0; i < qty; i++) arr.push(id);
  }
  return arr;
}

function randomDeck(pool, rng, targetSize = 40) {
  const all = expandPool(pool);
  for (let i = all.length - 1; i > 0; i--) {
    const j = Math.floor(rng() * (i + 1));
    [all[i], all[j]] = [all[j], all[i]];
  }
  return all.slice(0, Math.min(targetSize, all.length)).sort();
}

function mutateDeck(deck, pool, rng) {
  const counts = {};
  for (const id of deck) counts[id] = (counts[id] || 0) + 1;
  const availableToAdd = [];
  for (const [id, maxQty] of Object.entries(pool)) {
    const cur = counts[id] || 0;
    if (cur < maxQty) availableToAdd.push(id);
  }
  if (!availableToAdd.length) return [...deck];
  const next = [...deck];
  const swaps = 1 + Math.floor(rng() * 3);
  for (let s = 0; s < swaps; s++) {
    const removeIdx = Math.floor(rng() * next.length);
    const removed = next[removeIdx];
    const addCandidates = Object.entries(pool)
      .filter(([id, maxQty]) => (counts[id] || 0) < maxQty && id !== removed)
      .map(([id]) => id);
    if (!addCandidates.length) break;
    const added = addCandidates[Math.floor(rng() * addCandidates.length)];
    next[removeIdx] = added;
    counts[removed] = (counts[removed] || 1) - 1;
    counts[added] = (counts[added] || 0) + 1;
  }
  return next.sort();
}

const WORKER_MAX_BUFFER = 32 * 1024 * 1024;
const READ_MAX_ATTEMPTS = 3;
const READ_RETRY_DELAY_MS = 150;
const RETRYABLE_NETWORK_ERROR_CODES = new Set([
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
]);

function isRetryableNetworkError(err, seen = new Set()) {
  if (!err || typeof err !== "object" || seen.has(err) || seen.size > 10) return false;
  seen.add(err);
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

function formatErrorDetail(err) {
  const cause = err?.cause;
  const code = cause?.code || err?.code;
  const message = cause?.message || err?.message || String(err);
  return code ? `${code}: ${message}` : message;
}

function delay(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

function defaultRunWorker({ decks, gamesPerOpp, baseSeed, bot, threads, opponents }) {
  const payload = {
    bot,
    baseSeed,
    gamesPerOpp,
    threads,
    opponents,
    decks,
  };
  return new Promise((resolve, reject) => {
    const child = spawn(process.execPath, [WORKER_PATH, "-"], {
      stdio: ["pipe", "pipe", "inherit"],
    });
    const chunks = [];
    let stdoutBytes = 0;
    let settled = false;

    const finishError = (err) => {
      if (settled) return;
      settled = true;
      if (child.pid && child.exitCode === null && !child.killed) child.kill();
      reject(err);
    };

    child.stdout.on("data", (chunk) => {
      if (settled) return;
      stdoutBytes += chunk.length;
      if (stdoutBytes > WORKER_MAX_BUFFER) {
        finishError(new Error(`Fleet worker stdout exceeded ${WORKER_MAX_BUFFER} bytes`));
        return;
      }
      chunks.push(chunk);
    });

    child.stdout.on("error", finishError);

    child.stdin.on("error", (err) => {
      if (err.code !== "EPIPE" && err.code !== "ERR_STREAM_DESTROYED") {
        finishError(err);
      }
    });

    child.on("error", finishError);

    child.on("close", (code, signal) => {
      if (settled) return;
      settled = true;
      if (code !== 0) {
        reject(
          new Error(
            signal
              ? `Fleet worker terminated by signal ${signal}`
              : `Fleet worker exited with code ${code}`,
          ),
        );
        return;
      }
      try {
        resolve(JSON.parse(Buffer.concat(chunks).toString("utf8")));
      } catch (err) {
        reject(err);
      }
    });

    child.stdin.end(JSON.stringify(payload));
  });
}

export async function runAutoOptimize(options = {}) {
  const trackerUrl = (
    options.trackerUrl ||
    process.env.TRACKER_URL ||
    "http://127.0.0.1:3000"
  ).replace(/\/+$/, "");
  const force = Boolean(options.force ?? process.env.FORCE === "1");
  const simSettings = normalizeSimSettings(
    options.simSettings || {
      bot: process.env.SIM_BOT,
      population: process.env.SIM_POPULATION,
      generations: process.env.SIM_GENERATIONS,
      gamesPerOpp: process.env.SIM_GAMES_PER_OPP,
      finalGamesPerOpp: process.env.SIM_FINAL_GAMES_PER_OPP,
    },
  );
  if (!isValidSimSettings(simSettings)) throw new Error("Invalid simulation settings or unsupported bot");
  const threads = normalizePositiveInt(
    options.threads ?? process.env.SIM_THREADS,
    Math.max(1, Math.min(4, os.cpus().length)),
  );
  const maxAttempts = normalizePositiveInt(
    options.maxAttempts ?? process.env.SIM_MAX_ATTEMPTS,
    3,
  );
  const cards = options.cards
    ? options.cards
    : JSON.parse(readFileSync(DEFAULT_CARDS_PATH, "utf8"));
  const opponents = options.opponents
    ? options.opponents
    : JSON.parse(readFileSync(DEFAULT_OPPONENTS_PATH, "utf8"));
  const optimizerVersion = String(options.optimizerVersion ?? OPTIMIZER_VERSION);
  const workerFn = options.workerFn || defaultRunWorker;
  const fetchImpl = options.fetchImpl || globalThis.fetch;
  const logger = options.logger || console;

  const cardById = new Map(cards.map((c) => [c.id, c]));
  const cardsHash = hashJsonData(cards);
  const opponentsHash = hashJsonData(opponents);

  const distributedEnabled = Boolean(
    options.coordinator ||
      options.distributed === true ||
      (options.distributed && typeof options.distributed === "object") ||
      (options.distributed !== false &&
        !options.workerFn &&
        (process.env.OPTIMIZER_MODE === "distributed" || process.env.DISTRIBUTED === "1")),
  );
  const distributedOpts =
    options.distributed && typeof options.distributed === "object" ? options.distributed : {};
  let coordinator = options.coordinator || null;
  let ownsCoordinator = false;
  const abortSignal = options.signal || null;

  const cacheEnabled =
    options.cache !== undefined ? Boolean(options.cache) : process.env.SIM_CACHE !== "0";
  const envCachePath = process.env.SIM_CACHE_PATH?.trim();
  const envDataDir = process.env.DATA_DIR?.trim();
  const hasExplicitSimEngineHash =
    typeof options.simEngineHash === "string" && options.simEngineHash.trim().length > 0;
  const resolvedCachePath = !cacheEnabled
    ? null
    : options.cachePath !== undefined
      ? options.workerFn && !hasExplicitSimEngineHash
        ? null
        : options.cachePath
      : options.workerFn
        ? null
        : envCachePath
          ? envCachePath
          : envDataDir
            ? path.join(envDataDir, "deck-eval-cache.json")
            : null;
  const simEngineHash = hasExplicitSimEngineHash
    ? options.simEngineHash.trim()
    : coordinator?.getInfo?.()?.compatibility?.simEngineHash ??
      computeFileSha256(distributedOpts.fleetWorkerPath || WORKER_PATH);
  const evalCache = cacheEnabled
    ? createDeckEvalCache({
        cachePath: resolvedCachePath,
        maxEntries: options.cacheMaxEntries,
        logger,
      })
    : null;
  const cacheStats = {
    hits: 0,
    misses: 0,
    gamesSaved: 0,
    gamesSimulated: 0,
  };

  function prepareCachedBatch({ decks, opponents: batchOpps, gamesPerOpp, baseSeed, bot }) {
    const expectedGames = gamesPerOpp * batchOpps.length;
    const cachedDeckResults = new Map();
    const duplicateDeckMap = new Map();
    const primaryKeysByIdx = new Map();
    const firstUncachedByKey = new Map();

    for (let i = 0; i < decks.length; i++) {
      const deck = decks[i];
      const key = buildDeckEvalCacheKey({
        simEngineHash,
        cardsHash,
        opponentsHash,
        bot,
        gamesPerOpp,
        baseSeed,
        deck,
      });
      const cached = evalCache ? evalCache.get(key, expectedGames) : null;
      if (cached) {
        cachedDeckResults.set(i, cached);
        continue;
      }
      const existingPrimary = firstUncachedByKey.get(key);
      if (existingPrimary !== undefined) {
        duplicateDeckMap.set(i, existingPrimary);
      } else {
        firstUncachedByKey.set(key, i);
        primaryKeysByIdx.set(i, key);
      }
    }

    return {
      expectedGames,
      cachedDeckResults,
      duplicateDeckMap,
      primaryKeysByIdx,
    };
  }

  function recordDistributedStageCacheStats(stageDecksCount, stageStats) {
    const cachedDecks = stageStats?.cachedDecks ?? 0;
    const cachedGames = stageStats?.cachedGames ?? 0;
    const totalGames = stageStats?.totalGames ?? 0;
    const restoredGames = stageStats?.restoredGames ?? 0;
    const newlyCompletedGames =
      stageStats?.newlyCompletedGames ?? Math.max(0, totalGames - cachedGames - restoredGames);
    cacheStats.hits += cachedDecks;
    cacheStats.misses += Math.max(0, stageDecksCount - cachedDecks);
    cacheStats.gamesSaved += cachedGames;
    cacheStats.gamesSimulated += newlyCompletedGames;
  }

  function recordBatchResults(results, primaryKeysByIdx, expectedGames) {
    if (!evalCache || primaryKeysByIdx.size === 0) return;
    for (const [deckIdx, key] of primaryKeysByIdx.entries()) {
      evalCache.set(key, results[deckIdx], expectedGames);
    }
    evalCache.save();
  }

  async function evaluateDecksLocal(req) {
    const expectedGames = req.gamesPerOpp * req.opponents.length;
    if (!evalCache) {
      const res = await workerFn(req);
      cacheStats.misses += req.decks.length;
      cacheStats.gamesSimulated += req.decks.length * expectedGames;
      return res;
    }

    const { cachedDeckResults, duplicateDeckMap, primaryKeysByIdx } = prepareCachedBatch(req);
    const hitDecks = cachedDeckResults.size + duplicateDeckMap.size;
    const missDecks = primaryKeysByIdx.size;
    cacheStats.hits += hitDecks;
    cacheStats.misses += missDecks;
    cacheStats.gamesSaved += hitDecks * expectedGames;
    cacheStats.gamesSimulated += missDecks * expectedGames;

    const resolved = new Array(req.decks.length);

    for (const [deckIdx, rec] of cachedDeckResults.entries()) {
      resolved[deckIdx] = { ...rec, name: req.decks[deckIdx].name };
    }

    const primaryIndices = [...primaryKeysByIdx.keys()];
    if (primaryIndices.length > 0) {
      const uncachedDecks = primaryIndices.map((idx) => req.decks[idx]);
      const workerRes = await workerFn({ ...req, decks: uncachedDecks });
      if (!Array.isArray(workerRes?.results) || workerRes.results.length !== uncachedDecks.length) {
        throw new Error(
          `Worker returned ${workerRes?.results?.length ?? "invalid"} results for ${uncachedDecks.length} decks`,
        );
      }
      for (let u = 0; u < primaryIndices.length; u++) {
        const origIdx = primaryIndices[u];
        resolved[origIdx] = { ...workerRes.results[u], name: req.decks[origIdx].name };
      }
      recordBatchResults(resolved, primaryKeysByIdx, expectedGames);
    }

    for (const [dupIdx, primaryIdx] of duplicateDeckMap.entries()) {
      resolved[dupIdx] = { ...resolved[primaryIdx], name: req.decks[dupIdx].name };
    }

    return { results: resolved };
  }

  function throwIfAborted() {
    if (abortSignal?.aborted) {
      const err = new Error("Optimization aborted");
      err.name = "AbortError";
      throw err;
    }
  }

  if (distributedEnabled && !coordinator) {
    throwIfAborted();
    const compatibility = buildCompatibilityStamp({
      protocolVersion: DISTRIBUTED_PROTOCOL_VERSION,
      optimizerVersion,
      simEngineHash,
      cardsHash,
      opponentsHash,
    });
    const checkpointPath =
      distributedOpts.checkpointPath !== undefined
        ? distributedOpts.checkpointPath
        : process.env.DISTRIBUTED_CHECKPOINT_FILE ||
          (process.env.DATA_DIR ? path.join(process.env.DATA_DIR, "optimizer-checkpoint.json") : null);
    const localWorkerThreads =
      distributedOpts.localWorkerThreads ??
      (process.env.COORDINATOR_LOCAL_THREADS !== undefined &&
      process.env.COORDINATOR_LOCAL_THREADS.trim() !== ""
        ? process.env.COORDINATOR_LOCAL_THREADS
        : threads);
    coordinator = createDistributedCoordinator({
      ...distributedOpts,
      compatibility,
      checkpointPath,
      localWorkerThreads,
      logger,
    });
    ownsCoordinator = true;
  }

  async function withReadRetry(label, fn) {
    for (let attempt = 1; attempt <= READ_MAX_ATTEMPTS; attempt++) {
      throwIfAborted();
      try {
        return await fn();
      } catch (err) {
        if (abortSignal?.aborted || !isRetryableNetworkError(err) || attempt === READ_MAX_ATTEMPTS) {
          throw err;
        }
        logger.log(
          `[auto-optimize] Transient error during ${label} (${formatErrorDetail(err)}); retrying (${attempt}/${READ_MAX_ATTEMPTS - 1})...`,
        );
        if (attempt > 1) await delay(READ_RETRY_DELAY_MS);
      }
    }
  }

  async function fetchCollection() {
    return withReadRetry("fetch collection", async () => {
      const init = { headers: { Connection: "close" } };
      if (abortSignal) init.signal = abortSignal;
      const res = await fetchImpl(`${trackerUrl}/api/collection`, init);
      if (!res.ok) {
        void res.body?.cancel().catch(() => {});
        throw new Error(`Failed to fetch collection: HTTP ${res.status}`);
      }
      return await res.json();
    });
  }

  async function fetchStoredResults() {
    return withReadRetry("fetch stored results", async () => {
      const init = { headers: { Connection: "close" } };
      if (abortSignal) init.signal = abortSignal;
      const res = await fetchImpl(`${trackerUrl}/api/results`, init);
      if (res.status === 404) {
        void res.body?.cancel().catch(() => {});
        return null;
      }
      if (!res.ok) {
        void res.body?.cancel().catch(() => {});
        throw new Error(`Failed to fetch stored results: HTTP ${res.status}`);
      }
      try {
        return await res.json();
      } catch (err) {
        if (err instanceof SyntaxError) return null;
        throw err;
      }
    });
  }

  async function postResults(report) {
    throwIfAborted();
    const init = {
      method: "POST",
      headers: {
        "Content-Type": "application/json",
        Connection: "close",
      },
      body: JSON.stringify(report),
    };
    if (abortSignal) init.signal = abortSignal;
    const res = await fetchImpl(`${trackerUrl}/api/results`, init);
    void res.body?.cancel().catch(() => {});
    if (res.status === 409) return { conflict: true };
    if (!res.ok) throw new Error(`Failed to post results: HTTP ${res.status}`);
    return { conflict: false };
  }

  async function hasCollectionChanged(expectedHash) {
    const latest = await fetchCollection();
    return latest.sha256 !== expectedHash;
  }

  let lastCollectionHash = null;
  const onAbort = () => {
    if (coordinator) {
      void coordinator.close();
    }
  };
  abortSignal?.addEventListener("abort", onAbort, { once: true });

  try {
  if (ownsCoordinator && coordinator) {
    const info = await coordinator.start();
    logger.log(
      `[auto-optimize] Distributed coordinator listening on ${info.url} (auth=${info.hasAuthToken ? "bearer" : "none"}, checkpoint=${info.checkpointPath || "disabled"})`,
    );
    if (typeof options.onCoordinatorReady === "function") {
      await options.onCoordinatorReady(coordinator, info);
    }
  } else if (coordinator && typeof options.onCoordinatorReady === "function") {
    await options.onCoordinatorReady(coordinator, coordinator.getInfo());
  }
  for (let attempt = 1; attempt <= maxAttempts; attempt++) {
    throwIfAborted();
    logger.log(`[auto-optimize] Fetching collection and stored results from ${trackerUrl} (attempt ${attempt}/${maxAttempts})`);
    const [collection, storedResults] = await Promise.all([
      fetchCollection(),
      fetchStoredResults(),
    ]);
    lastCollectionHash = collection.sha256;

    const collectionLegends = collection.collectionLegends || {};
    const collectionMain = collection.collectionMain || {};
    const fingerprint = computeOptimizationFingerprint({
      optimizerVersion,
      collectionHash: collection.sha256,
      simSettings,
      cardsHash,
      opponentsHash,
    });

    const freshness = evaluateResultsFreshness(storedResults, {
      collectionHash: collection.sha256,
      collectionLegends,
      collectionMain,
      cardById,
      simSettings,
      optimizerVersion,
      cardsHash,
      opponentsHash,
    });

    if (!force && freshness.isCurrent) {
      coordinator?.clearCheckpoint();
      logger.log(
        `[auto-optimize] Stored result is fresh (status=${storedResults.status}, fingerprint=${fingerprint.slice(0, 12)}). Skipping.`,
      );
      return {
        action: "skipped",
        status: storedResults.status,
        collectionHash: collection.sha256,
        fingerprint,
        attempts: attempt,
      };
    }

    const reason = force ? "forced" : freshness.status;
    logger.log(
      `[auto-optimize] Recomputing (reason=${reason}, mode=${coordinator ? "distributed" : "local"}, collection=${collection.sha256.slice(0, 12)}, fingerprint=${fingerprint.slice(0, 12)})...`,
    );

    const reportMeta = {
      collectionHash: collection.sha256,
      fingerprint,
      optimizerVersion,
      simSettings,
      cardsHash,
      opponentsHash,
    };

    if (!hasViableTrio(collectionLegends, collectionMain, cardById)) {
      const report = {
        status: "no_viable_trio",
        generatedAt: new Date().toISOString(),
        ...reportMeta,
        summary:
          "No viable Legend trios with at least 40 matching main-deck cards in the current collection.",
        champion: null,
        topDecks: [],
      };
      const post = await postResults(report);
      if (post.conflict) {
        coordinator?.clearCheckpoint();
        logger.log(
          "[auto-optimize] Collection changed before recording no-viable-trio result; retrying with latest collection...",
        );
        continue;
      }
      coordinator?.clearCheckpoint();
      logger.log(
        "[auto-optimize] Recorded no-viable-trio status (no viable Legend trios with >= 40 matching main-deck cards).",
      );
      return {
        action: "updated",
        status: "no_viable_trio",
        collectionHash: collection.sha256,
        fingerprint,
        attempts: attempt,
        report,
      };
    }

    const trios = getViableTrios(collectionLegends, collectionMain, cardById);

    const persistCheckpoint = (state) => {
      if (!coordinator) return;
      coordinator.saveCheckpoint({
        ...reportMeta,
        ...state,
      });
    };

    const restored = coordinator
      ? coordinator.loadCheckpoint({
          ...reportMeta,
          trios,
        })
      : null;

    if (coordinator) {
      coordinator.startRun({
        fingerprint,
        collectionHash: collection.sha256,
      });
    }

    let rng;
    let candidates;
    let startPhase = "evolve";
    let startTrioIndex = 0;
    let startGen = 0;
    let restoredPop = null;
    let restoredStage = null;

    if (restored) {
      rng = mulberry32(restored.rngState);
      candidates = restored.candidates;
      startPhase = restored.phase;
      startTrioIndex = restored.trioIndex;
      startGen = restored.generation ?? 0;
      restoredPop = restored.population ?? null;
      restoredStage = restored.currentStage ?? null;
      logger.log(
        `[auto-optimize] Resuming from checkpoint (phase=${startPhase}, trio=${startTrioIndex}/${trios.length}, gen=${startGen})...`,
      );
    } else {
      rng = mulberry32(computeTrioSeed(trios[0]));
      candidates = [];
    }

    let collectionChangedMidRun = false;

    if (startPhase === "evolve") {
      for (let trioIndex = startTrioIndex; trioIndex < trios.length; trioIndex++) {
        const trio = trios[trioIndex];
        logger.log(`[auto-optimize] Evolving trio ${trio.id} (pool=${trio.total} cards)...`);
        let pop;
        let genStart = 0;
        if (trioIndex === startTrioIndex && restoredPop) {
          pop = restoredPop;
          genStart = startGen;
          restoredPop = null;
        } else {
          rng = mulberry32(computeTrioSeed(trio));
          pop = Array.from({ length: simSettings.population }, (_, idx) => ({
            name: `${trio.id}#init-${idx}`,
            trio: trio.id,
            legends: trio.legends,
            main: randomDeck(trio.pool, rng, 40),
          }));
        }

        for (let gen = genStart; gen < simSettings.generations; gen++) {
          throwIfAborted();
          const stageId = `evolve:t${trioIndex}:g${gen}`;
          const stageRestored = restoredStage && restoredStage.stageId === stageId ? restoredStage : null;
          if (stageRestored) restoredStage = null;
          const rngStateAtStageStart = rng.getState();

          const stageDecks = pop.map((d) => ({
            name: d.name,
            legends: d.legends,
            main: d.main,
            sideboard: [],
          }));
          const stageBaseSeed = 10000 + gen * 1000;

          let res;
          if (coordinator) {
            const batch = evalCache
              ? prepareCachedBatch({
                  decks: stageDecks,
                  opponents,
                  gamesPerOpp: simSettings.gamesPerOpp,
                  baseSeed: stageBaseSeed,
                  bot: simSettings.bot,
                })
              : null;
            const stageOutcome = await coordinator.evaluateStage({
              stageId,
              decks: stageDecks,
              opponents,
              gamesPerOpp: simSettings.gamesPerOpp,
              baseSeed: stageBaseSeed,
              bot: simSettings.bot,
              restoredStage: stageRestored,
              cachedDeckResults: batch?.cachedDeckResults || null,
              duplicateDeckMap: batch?.duplicateDeckMap || null,
              onProgressCheckpoint: (currentStage) =>
                persistCheckpoint({
                  phase: "evolve",
                  trioIndex,
                  generation: gen,
                  rngState: rngStateAtStageStart,
                  population: pop,
                  candidates,
                  currentStage,
                }),
              checkCollectionChanged: () => hasCollectionChanged(collection.sha256),
            });
            if (stageOutcome.cancelled) {
              if (stageOutcome.reason === "collection_changed") {
                collectionChangedMidRun = true;
                break;
              }
              throw new Error(`Distributed stage ${stageId} cancelled (${stageOutcome.reason})`);
            }
            res = stageOutcome.result;
            recordDistributedStageCacheStats(stageDecks.length, stageOutcome.stats);
            if (batch) {
              recordBatchResults(res.results, batch.primaryKeysByIdx, batch.expectedGames);
            }
          } else {
            res = await evaluateDecksLocal({
              decks: stageDecks,
              gamesPerOpp: simSettings.gamesPerOpp,
              baseSeed: stageBaseSeed,
              bot: simSettings.bot,
              threads,
              opponents,
              phase: "evolve",
              trio: trio.id,
              generation: gen,
              attempt,
            });
          }

          if (await hasCollectionChanged(collection.sha256)) {
            collectionChangedMidRun = true;
            break;
          }

          const scored = pop.map((d, idx) => ({
            ...d,
            winRate: res.results[idx].winRate,
            wins: res.results[idx].wins,
            games: res.results[idx].games,
          }));
          scored.sort((a, b) => b.winRate - a.winRate);
          const elites = scored.slice(0, Math.max(2, Math.floor(simSettings.population / 3)));
          logger.log(
            `  gen ${gen + 1}/${simSettings.generations}: best ${(elites[0].winRate * 100).toFixed(2)}%`,
          );
          if (gen === simSettings.generations - 1) {
            candidates.push(...elites.slice(0, 2));
            if (trioIndex + 1 < trios.length) {
              persistCheckpoint({
                phase: "evolve",
                trioIndex: trioIndex + 1,
                generation: 0,
                rngState: computeTrioSeed(trios[trioIndex + 1]),
                population: null,
                candidates,
                currentStage: null,
              });
            } else {
              persistCheckpoint({
                phase: "final",
                trioIndex: trios.length,
                generation: 0,
                rngState: rng.getState(),
                population: null,
                candidates,
                currentStage: null,
              });
            }
          } else {
            const nextPop = [...elites];
            while (nextPop.length < simSettings.population) {
              const parent = elites[Math.floor(rng() * elites.length)];
              nextPop.push({
                name: `${trio.id}#g${gen + 1}-${nextPop.length}`,
                trio: trio.id,
                legends: trio.legends,
                main: mutateDeck(parent.main, trio.pool, rng),
              });
            }
            pop = nextPop;
            persistCheckpoint({
              phase: "evolve",
              trioIndex,
              generation: gen + 1,
              rngState: rng.getState(),
              population: pop,
              candidates,
              currentStage: null,
            });
          }
        }

        if (collectionChangedMidRun) break;
      }
    }

    if (collectionChangedMidRun) {
      coordinator?.cancelRun("collection_changed");
      coordinator?.clearCheckpoint();
      logger.log(
        "[auto-optimize] Collection changed during evolution; discarding stale run and retrying...",
      );
      continue;
    }

    throwIfAborted();
    logger.log(
      `[auto-optimize] Running final evaluation on ${candidates.length} finalists (${simSettings.finalGamesPerOpp} games/opp × ${opponents.length} opps)...`,
    );
    const finalDecks = candidates.map((d, i) => ({
      name: `${d.trio}#${i + 1}`,
      legends: d.legends,
      main: d.main,
      sideboard: [],
    }));
    let finalRes;
    if (coordinator) {
      const stageId = "final";
      const stageRestored = restoredStage && restoredStage.stageId === stageId ? restoredStage : null;
      const rngStateAtFinal = rng.getState();
      const batch = evalCache
        ? prepareCachedBatch({
            decks: finalDecks,
            opponents,
            gamesPerOpp: simSettings.finalGamesPerOpp,
            baseSeed: 90000,
            bot: simSettings.bot,
          })
        : null;
      const stageOutcome = await coordinator.evaluateStage({
        stageId,
        decks: finalDecks,
        opponents,
        gamesPerOpp: simSettings.finalGamesPerOpp,
        baseSeed: 90000,
        bot: simSettings.bot,
        restoredStage: stageRestored,
        cachedDeckResults: batch?.cachedDeckResults || null,
        duplicateDeckMap: batch?.duplicateDeckMap || null,
        onProgressCheckpoint: (currentStage) =>
          persistCheckpoint({
            phase: "final",
            trioIndex: trios.length,
            generation: 0,
            rngState: rngStateAtFinal,
            population: null,
            candidates,
            currentStage,
          }),
        checkCollectionChanged: () => hasCollectionChanged(collection.sha256),
      });
      if (stageOutcome.cancelled) {
        if (stageOutcome.reason === "collection_changed") {
          coordinator.cancelRun("collection_changed");
          coordinator.clearCheckpoint();
          logger.log(
            "[auto-optimize] Collection changed during final evaluation; discarding stale result and retrying...",
          );
          continue;
        }
        throw new Error(`Distributed stage final cancelled (${stageOutcome.reason})`);
      }
      finalRes = stageOutcome.result;
      recordDistributedStageCacheStats(finalDecks.length, stageOutcome.stats);
      if (batch) {
        recordBatchResults(finalRes.results, batch.primaryKeysByIdx, batch.expectedGames);
      }
    } else {
      finalRes = await evaluateDecksLocal({
        decks: finalDecks,
        gamesPerOpp: simSettings.finalGamesPerOpp,
        baseSeed: 90000,
        bot: simSettings.bot,
        threads,
        opponents,
        phase: "final",
        attempt,
      });
    }

    if (await hasCollectionChanged(collection.sha256)) {
      coordinator?.cancelRun("collection_changed");
      coordinator?.clearCheckpoint();
      logger.log(
        "[auto-optimize] Collection changed during final evaluation; discarding stale result and retrying...",
      );
      continue;
    }

    const ranked = candidates
      .map((d, i) => ({
        ...d,
        name: `${d.trio}#${i + 1}`,
        mediumWinRate: finalRes.results[i].winRate,
        wins: finalRes.results[i].wins,
        losses: finalRes.results[i].losses,
        draws: finalRes.results[i].draws,
        games: finalRes.results[i].games,
      }))
      .sort((a, b) => b.mediumWinRate - a.mediumWinRate);

    const champ = ranked[0];
    const title = `Champion (${champ.trio}, ${champ.main.length}c)`;
    const report = {
      status: "ok",
      generatedAt: new Date().toISOString(),
      ...reportMeta,
      summary: `Auto-optimized champion (${champ.trio}, ${champ.main.length} cards): ${(champ.mediumWinRate * 100).toFixed(2)}% ${simSettings.bot} WR (${champ.wins}W-${champ.losses}L across ${champ.games} games vs ${opponents.length} opponents).`,
      champion: {
        name: title,
        trio: champ.trio,
        size: champ.main.length,
        mediumWinRate: champ.mediumWinRate,
        bot: simSettings.bot,
        legends: champ.legends,
        main: champ.main,
        decklistText: formatDecklist(title, champ.legends, champ.main, cardById),
      },
      topDecks: ranked.slice(0, 5).map((d, idx) => ({
        rank: idx + 1,
        name: d.name,
        trio: d.trio,
        size: d.main.length,
        mediumWinRate: d.mediumWinRate,
      })),
    };

    const post = await postResults(report);
    if (post.conflict) {
      coordinator?.cancelRun("collection_changed");
      coordinator?.clearCheckpoint();
      logger.log(
        "[auto-optimize] Server rejected stale result because collection changed; retrying with latest collection...",
      );
      continue;
    }

    coordinator?.cancelRun("completed");
    coordinator?.clearCheckpoint();
    if (evalCache) {
      const totalDecks = cacheStats.hits + cacheStats.misses;
      const totalGames = cacheStats.gamesSaved + cacheStats.gamesSimulated;
      logger.log(
        `[auto-optimize] Cache: ${cacheStats.hits}/${totalDecks} deck hits (${cacheStats.gamesSaved}/${totalGames} games skipped).`,
      );
    }
    logger.log(
      `[auto-optimize] Done! Posted champion ${title} (${(champ.mediumWinRate * 100).toFixed(2)}% WR).`,
    );
    return {
      action: "updated",
      status: "ok",
      collectionHash: collection.sha256,
      fingerprint,
      attempts: attempt,
      cacheStats,
      report,
    };
  }

  coordinator?.cancelRun("aborted");
  coordinator?.clearCheckpoint();
  logger.log(
    `[auto-optimize] Collection changed during optimization across ${maxAttempts} attempt(s); discarded stale results.`,
  );
  return {
    action: "aborted",
    reason: "collection_changed",
    attempts: maxAttempts,
    collectionHash: lastCollectionHash,
  };
  } finally {
    abortSignal?.removeEventListener("abort", onAbort);
    if (ownsCoordinator && coordinator) {
      await coordinator.close();
    }
  }
}

if (process.argv[1] && path.resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
  const force = process.argv.includes("--force") || process.env.FORCE === "1";
  const cache = process.argv.includes("--no-cache") ? false : undefined;
  const distributed =
    process.argv.includes("--distributed") ||
    process.env.OPTIMIZER_MODE === "distributed" ||
    process.env.DISTRIBUTED === "1";
  let signal;
  if (distributed) {
    const controller = new AbortController();
    signal = controller.signal;
    const onSignal = (sig) => {
      if (controller.signal.aborted) {
        process.exit(sig === "SIGINT" ? 130 : 143);
      }
      console.log(`[auto-optimize] Received ${sig}; shutting down (checkpoint preserved if active)...`);
      controller.abort();
    };
    process.on("SIGINT", () => onSignal("SIGINT"));
    process.on("SIGTERM", () => onSignal("SIGTERM"));
  }
  try {
    const result = await runAutoOptimize({ force, cache, distributed, signal });
    if (result.action === "aborted") process.exitCode = 1;
  } catch (err) {
    console.error("[auto-optimize] Error:", err);
    process.exitCode = 1;
  }
}
