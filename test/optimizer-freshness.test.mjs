import { execFile } from "node:child_process";
import { createServer } from "node:http";
import { promisify } from "node:util";
import test from "node:test";
import assert from "node:assert/strict";
import {
  existsSync,
  mkdtempSync,
  readFileSync,
  rmSync,
  unlinkSync,
  writeFileSync,
} from "node:fs";
import os from "node:os";
import path from "node:path";
import vm from "node:vm";
import { fileURLToPath } from "node:url";

import {
  OPTIMIZER_VERSION,
  computeOptimizationFingerprint,
  evaluateResultsFreshness,
  hashJsonData,
  isStoredResultUsableForRun,
} from "../src/freshness.mjs";
import { createAppServer } from "../src/server.mjs";
import { runAutoOptimize } from "../sim/auto-optimize.mjs";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const APP_ROOT = path.resolve(__dirname, "..");
const CARDS = JSON.parse(readFileSync(path.join(APP_ROOT, "data/cards.json"), "utf8"));
const OPPONENTS = JSON.parse(readFileSync(path.join(APP_ROOT, "sim/opponents-11.json"), "utf8"));
const INDEX_HTML = readFileSync(path.join(APP_ROOT, "public/index.html"), "utf8");

const QUIET_LOGGER = { log() {}, error() {} };

const TINY_SIM_SETTINGS = {
  bot: "medium",
  population: 4,
  generations: 2,
  gamesPerOpp: 1,
  finalGamesPerOpp: 2,
};

function optimize(server, workerFn, options = {}) {
  return runAutoOptimize({
    trackerUrl: server.baseUrl,
    simSettings: TINY_SIM_SETTINGS,
    workerFn,
    force: false,
    logger: QUIET_LOGGER,
    ...options,
  });
}

function makeDeterministicWorker(onCall = null) {
  let calls = 0;
  async function workerFn(req) {
    calls++;
    for (const deck of req.decks) {
      assert.ok(Array.isArray(deck.sideboard), "Each worker deck must include a sideboard array");
    }
    if (onCall) {
      await onCall(req, calls);
    }
    const results = req.decks.map((deck, idx) => {
      const games = req.gamesPerOpp * req.opponents.length;
      const wins = Math.max(0, Math.min(games, games - (idx % Math.max(1, games))));
      const losses = games - wins;
      return {
        name: deck.name,
        wins,
        losses,
        draws: 0,
        games,
        winRate: games > 0 ? Number((wins / games).toFixed(4)) : 0,
      };
    });
    return { results };
  }
  workerFn.getCalls = () => calls;
  workerFn.resetCalls = () => {
    calls = 0;
  };
  return workerFn;
}

async function startTempServer(options = {}) {
  const dataDir = options.dataDir || mkdtempSync(path.join(os.tmpdir(), "cp-tcg-test-"));
  const ownTempDir = !options.dataDir;
  const app = createAppServer({ ...options, dataDir });
  await new Promise((resolve) => app.server.listen(0, "127.0.0.1", resolve));
  const { port } = app.server.address();
  const baseUrl = `http://127.0.0.1:${port}`;
  return {
    ...app,
    baseUrl,
    async close() {
      await new Promise((resolve) => app.server.close(resolve));
      if (ownTempDir) {
        rmSync(dataDir, { recursive: true, force: true });
      }
    },
  };
}

async function apiJson(baseUrl, pathname, init) {
  const res = await fetch(`${baseUrl}${pathname}`, init);
  const body = await res.json();
  return { status: res.status, ok: res.ok, body };
}

test("computeOptimizationFingerprint is deterministic and sensitive to collection, settings, version, cards, opponents (excluding threads)", () => {
  const base = {
    optimizerVersion: OPTIMIZER_VERSION,
    collectionHash: "a".repeat(64),
    simSettings: { ...TINY_SIM_SETTINGS },
    cardsHash: hashJsonData(CARDS),
    opponentsHash: hashJsonData(OPPONENTS),
  };

  const fpBase = computeOptimizationFingerprint(base);
  const fpSameReordered = computeOptimizationFingerprint({
    ...base,
    simSettings: {
      finalGamesPerOpp: TINY_SIM_SETTINGS.finalGamesPerOpp,
      gamesPerOpp: TINY_SIM_SETTINGS.gamesPerOpp,
      generations: TINY_SIM_SETTINGS.generations,
      population: TINY_SIM_SETTINGS.population,
      bot: TINY_SIM_SETTINGS.bot,
    },
  });
  assert.equal(fpBase, fpSameReordered);

  // Threads is ignored when computing fingerprint
  const fpWithThreads = computeOptimizationFingerprint({
    ...base,
    simSettings: { ...TINY_SIM_SETTINGS, threads: 8 },
  });
  assert.equal(fpBase, fpWithThreads);

  // Every relevant input changes the fingerprint
  assert.notEqual(
    fpBase,
    computeOptimizationFingerprint({ ...base, collectionHash: "b".repeat(64) }),
  );
  assert.notEqual(
    fpBase,
    computeOptimizationFingerprint({ ...base, optimizerVersion: "999" }),
  );
  assert.notEqual(
    fpBase,
    computeOptimizationFingerprint({ ...base, cardsHash: "c".repeat(64) }),
  );
  assert.notEqual(
    fpBase,
    computeOptimizationFingerprint({ ...base, opponentsHash: "d".repeat(64) }),
  );

  for (const [key, value] of [
    ["bot", "hard-main"],
    ["population", 6],
    ["generations", 3],
    ["gamesPerOpp", 2],
    ["finalGamesPerOpp", 5],
  ]) {
    assert.notEqual(
      fpBase,
      computeOptimizationFingerprint({
        ...base,
        simSettings: { ...TINY_SIM_SETTINGS, [key]: value },
      }),
      `Changing ${key} must change fingerprint`,
    );
  }
});

test("legacy seed report is preserved with clear legacy status, ignores last-sim-hash.txt, upgrades on optimize, skips when fresh, and honors force", async () => {
  const srv = await startTempServer();
  try {
    const col = (await apiJson(srv.baseUrl, "/api/collection")).body;
    const initialRes = (await apiJson(srv.baseUrl, "/api/results")).body;

    // Preserved legacy seed report with clear legacy status (not current)
    assert.equal(initialRes.status, "legacy");
    assert.equal(initialRes.freshness.status, "legacy");
    assert.equal(initialRes.freshness.isLegacy, true);
    assert.equal(initialRes.freshness.isCurrent, false);
    assert.ok(initialRes.champion?.decklistText, "Legacy seed champion should be preserved");

    // Pre-populate a matching last-sim-hash.txt to prove it is no longer authoritative
    const legacyHashFile = path.join(srv.dataDir, "last-sim-hash.txt");
    writeFileSync(legacyHashFile, `${col.sha256}\n`, "utf8");

    const worker = makeDeterministicWorker();
    const run1 = await optimize(srv, worker, { threads: 1 });
    assert.equal(run1.action, "updated");
    assert.equal(run1.status, "ok");
    assert.ok(worker.getCalls() > 0);

    const afterRun1 = (await apiJson(srv.baseUrl, "/api/results")).body;
    assert.equal(afterRun1.status, "ok");
    assert.equal(afterRun1.freshness.status, "current");
    assert.equal(afterRun1.freshness.isCurrent, true);
    assert.equal(afterRun1.fingerprint, run1.fingerprint);
    assert.ok(afterRun1.champion?.decklistText);

    const unsupported = structuredClone(afterRun1);
    unsupported.simSettings.bot = "unknown";
    unsupported.fingerprint = computeOptimizationFingerprint(unsupported);
    const rejected = await apiJson(srv.baseUrl, "/api/results", {
      method: "POST", body: JSON.stringify(unsupported),
    });
    assert.equal(rejected.status, 422);
    assert.equal((await apiJson(srv.baseUrl, "/api/results")).body.fingerprint, run1.fingerprint);

    const badDeck = structuredClone(afterRun1);
    badDeck.champion.main.fill(badDeck.champion.main[0]);
    writeFileSync(srv.resultsFile, JSON.stringify(badDeck));
    assert.equal((await apiJson(srv.baseUrl, "/api/results")).body.status, "stale");

    const invalid = structuredClone(afterRun1);
    invalid.champion.legends = [null, null, null];
    invalid.champion.decklistText = "garbage";
    writeFileSync(srv.resultsFile, JSON.stringify(invalid));
    assert.equal((await apiJson(srv.baseUrl, "/api/results")).body.status, "stale");
    assert.equal((await optimize(srv, worker)).action, "updated");

    // Second run with same inputs (even with different threads) skips
    worker.resetCalls();
    const run2 = await optimize(srv, worker, { threads: 4 });
    assert.equal(run2.action, "skipped");
    assert.equal(run2.status, "ok");
    assert.equal(worker.getCalls(), 0);

    // FORCE recomputes even when stored result is current and matches fingerprint
    const runForced = await optimize(srv, worker, { force: true, threads: 1 });
    assert.equal(runForced.action, "updated");
    assert.equal(runForced.status, "ok");
    assert.ok(worker.getCalls() > 0);

    // Ensure optimizer did not create a new last-sim-hash.txt when deleted
    unlinkSync(legacyHashFile);
    await optimize(srv, worker, { force: true, threads: 1 });
    assert.equal(existsSync(legacyHashFile), false);
  } finally {
    await srv.close();
  }
});

test("missing results, corrupt results, and sim settings changes must recompute", async () => {
  const srv = await startTempServer();
  try {
    const worker = makeDeterministicWorker();

    // First produce a fresh result
    const initialRun = await optimize(srv, worker);
    assert.equal(initialRun.action, "updated");

    // 1. Delete latest-results.json -> must NOT resurrect initial-results.json, must return missing & recompute
    unlinkSync(srv.resultsFile);
    const missingRes = (await apiJson(srv.baseUrl, "/api/results")).body;
    assert.equal(missingRes.empty, true);
    assert.equal(missingRes.status, "missing");
    assert.equal(missingRes.freshness.status, "missing");
    assert.equal(missingRes.champion, null);

    worker.resetCalls();
    const recomputeMissing = await optimize(srv, worker);
    assert.equal(recomputeMissing.action, "updated");
    assert.ok(worker.getCalls() > 0);

    // 2. Corrupt latest-results.json -> returns missing (no 500) and recomputes
    writeFileSync(srv.resultsFile, "{corrupt json", "utf8");
    const corruptResp = await apiJson(srv.baseUrl, "/api/results");
    assert.equal(corruptResp.status, 200);
    assert.equal(corruptResp.body.freshness.status, "missing");
    assert.equal(corruptResp.body.champion, null);

    worker.resetCalls();
    const recomputeCorrupt = await optimize(srv, worker);
    assert.equal(recomputeCorrupt.action, "updated");
    assert.ok(worker.getCalls() > 0);

    // 3. Changing any relevant simulation setting must recompute
    for (const [key, nextVal] of [
      ["bot", "hard-main"],
      ["population", 5],
      ["generations", 3],
      ["gamesPerOpp", 2],
      ["finalGamesPerOpp", 3],
    ]) {
      const nextSettings = { ...TINY_SIM_SETTINGS, [key]: nextVal };
      worker.resetCalls();
      const runChanged = await optimize(srv, worker, { simSettings: nextSettings });
      assert.equal(runChanged.action, "updated", `Changing ${key} should recompute`);
      assert.ok(worker.getCalls() > 0);

      // Re-running with the same changed settings should now skip
      worker.resetCalls();
      const runSame = await optimize(srv, worker, { simSettings: nextSettings });
      assert.equal(runSame.action, "skipped", `Repeating unchanged ${key} should skip`);
      assert.equal(worker.getCalls(), 0);
    }
  } finally {
    await srv.close();
  }
});

test("version, cards, or opponents changes invalidate stored results as stale and trigger recompute", async () => {
  const dataDir = mkdtempSync(path.join(os.tmpdir(), "cp-tcg-ver-"));
  try {
    const worker = makeDeterministicWorker();

    // Run server v2 and produce a current report
    const srv1 = await startTempServer({ dataDir, optimizerVersion: "2" });
    try {
      const r1 = await optimize(srv1, worker, { optimizerVersion: "2" });
      assert.equal(r1.action, "updated");
    } finally {
      await srv1.close();
    }

    // Restart with bumped optimizerVersion -> stored report is now stale and hides outdated champion
    const srv2 = await startTempServer({ dataDir, optimizerVersion: "3" });
    try {
      const resBefore = (await apiJson(srv2.baseUrl, "/api/results")).body;
      assert.equal(resBefore.freshness.status, "stale");
      assert.equal(resBefore.freshness.isCurrent, false);
      assert.equal(resBefore.champion, null);

      worker.resetCalls();
      const r2 = await optimize(srv2, worker, { optimizerVersion: "3" });
      assert.equal(r2.action, "updated");
      assert.ok(worker.getCalls() > 0);

      // Now run optimizer with modified opponents -> must recompute even though server has v3
      const modifiedOpponents = OPPONENTS.slice(0, Math.max(1, OPPONENTS.length - 1));
      worker.resetCalls();
      await assert.rejects(optimize(srv2, worker, { optimizerVersion: "3", opponents: modifiedOpponents }), /HTTP 422/);
      assert.ok(worker.getCalls() > 0);
      assert.equal((await apiJson(srv2.baseUrl, "/api/results")).body.fingerprint, r2.fingerprint);
    } finally {
      await srv2.close();
    }

    // Restart server with modified cards -> stored report is stale
    const modifiedCards = CARDS.map((c, idx) => (idx === 0 ? { ...c, text: `${c.text} (errata)` } : c));
    const srv3 = await startTempServer({ dataDir, optimizerVersion: "3", cards: modifiedCards });
    try {
      const resCardsChanged = (await apiJson(srv3.baseUrl, "/api/results")).body;
      assert.equal(resCardsChanged.freshness.status, "stale");
      assert.equal(resCardsChanged.champion, null);
    } finally {
      await srv3.close();
    }
  } finally {
    rmSync(dataDir, { recursive: true, force: true });
  }
});

test("stale results and no-viable-trio do not show outdated champion as current; reverting restores preserved report", async () => {
  const srv = await startTempServer();
  try {
    const worker = makeDeterministicWorker();

    // Establish a current champion
    const first = await optimize(srv, worker);
    assert.equal(first.action, "updated");
    assert.equal(first.status, "ok");

    // Mutate collection by +1 card -> POST /api/card immediately returns stale results with champion: null
    const addResp = await apiJson(srv.baseUrl, "/api/card", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ id: "floor_it", delta: 1 }),
    });
    assert.equal(addResp.status, 200);
    assert.equal(addResp.body.results.freshness.status, "stale");
    assert.equal(addResp.body.results.champion, null);
    assert.deepEqual(addResp.body.results.topDecks, []);

    // Reverting the mutation restores current status (stored file was not destroyed)
    const revertResp = await apiJson(srv.baseUrl, "/api/card", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ id: "floor_it", delta: -1 }),
    });
    assert.equal(revertResp.body.results.freshness.status, "current");
    assert.ok(revertResp.body.results.champion?.decklistText);

    // Remove Legends so fewer than 3 Legends remain -> no viable trio
    const col = (await apiJson(srv.baseUrl, "/api/collection")).body;
    const legendIds = Object.keys(col.collectionLegends);
    for (const id of legendIds.slice(0, legendIds.length - 2)) {
      const r = await apiJson(srv.baseUrl, "/api/card", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ id, count: 0 }),
      });
      assert.equal(r.body.results.freshness.status, "stale");
      assert.equal(r.body.results.champion, null);
    }

    // Run optimizer -> records explicit no_viable_trio replacing old champion
    worker.resetCalls();
    const noTrioRun = await optimize(srv, worker, {
      async fetchImpl(url, init) {
        const response = await fetch(url, init);
        if (init?.method !== "POST") return response;
        await response.body.cancel();
        return new Response(null, { status: response.status });
      },
    });
    assert.equal(noTrioRun.action, "updated");
    assert.equal(noTrioRun.status, "no_viable_trio");
    assert.equal(worker.getCalls(), 0);

    const noTrioStored = (await apiJson(srv.baseUrl, "/api/results")).body;
    assert.equal(noTrioStored.status, "no_viable_trio");
    assert.equal(noTrioStored.freshness.status, "no_viable_trio");
    assert.equal(noTrioStored.freshness.isCurrent, true);
    assert.equal(noTrioStored.champion, null);
    assert.deepEqual(noTrioStored.topDecks, []);

    // Running optimizer again with same non-viable collection skips
    const noTrioRepeat = await optimize(srv, worker);
    assert.equal(noTrioRepeat.action, "skipped");
    assert.equal(noTrioRepeat.status, "no_viable_trio");

    // Bulk-adding a missing Legend back flips status to stale and optimizer recovers a champion
    const restoreLegend = CARDS.find((c) => c.id === legendIds[0]);
    const bulkResp = await apiJson(srv.baseUrl, "/api/bulk-add", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ text: `1 ${restoreLegend.displayName}` }),
    });
    assert.equal(bulkResp.status, 200);
    assert.equal(bulkResp.body.results.freshness.status, "stale");
    assert.equal(bulkResp.body.results.champion, null);

    const recovered = await optimize(srv, worker);
    assert.equal(recovered.action, "updated");
    assert.equal(recovered.status, "ok");
    assert.ok(recovered.report.champion?.decklistText);
  } finally {
    await srv.close();
  }
});

test("legacy pre-fingerprint report with real collectionHash is preserved as legacy until collection changes", async () => {
  const srv = await startTempServer();
  try {
    const col = (await apiJson(srv.baseUrl, "/api/collection")).body;
    const legacyReport = {
      generatedAt: "2026-12-05T00:00:00.000Z",
      collectionHash: col.sha256,
      summary: "Legacy auto-optimized champion",
      champion: {
        name: "Legacy Champ",
        trio: "Jackie+V+Viktor",
        size: 40,
        mediumWinRate: 0.5,
        legends: [
          "jackie_welles_pour_one_out_for_me",
          "v_corporate_exile",
          "viktor_vektor_sit_down_and_relax",
        ],
        decklistText: "# Legacy Champ\n\n// Legends (3)\n1 Jackie Welles: Pour One Out For Me",
      },
      topDecks: [],
    };
    writeFileSync(srv.resultsFile, JSON.stringify(legacyReport, null, 2), "utf8");

    const resMatching = (await apiJson(srv.baseUrl, "/api/results")).body;
    assert.equal(resMatching.status, "legacy");
    assert.equal(resMatching.freshness.status, "legacy");
    assert.equal(resMatching.freshness.isLegacy, true);
    assert.equal(resMatching.freshness.isCurrent, false);
    assert.equal(resMatching.champion.name, "Legacy Champ");

    // Mutate collection -> legacy report becomes stale and champion is hidden
    const mutated = await apiJson(srv.baseUrl, "/api/card", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ id: "delamain_cab", delta: 1 }),
    });
    assert.equal(mutated.body.results.freshness.status, "stale");
    assert.equal(mutated.body.results.freshness.isLegacy, true);
    assert.equal(mutated.body.results.champion, null);

    // Undo mutation -> preserved legacy report is still intact on disk
    const undone = await apiJson(srv.baseUrl, "/api/card", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ id: "delamain_cab", delta: -1 }),
    });
    assert.equal(undone.body.results.freshness.status, "legacy");
    assert.equal(undone.body.results.champion.name, "Legacy Champ");
  } finally {
    await srv.close();
  }
});

test("handles collection changes during optimization (mid-evolution, mid-final, 409 server guard, and max-attempts abort)", async () => {
  const srv = await startTempServer();
  try {
    // 1. Direct POST /api/results with stale collectionHash is rejected atomically with 409
    const stalePost = await apiJson(srv.baseUrl, "/api/results", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({
        status: "ok",
        collectionHash: "0".repeat(64),
        champion: { name: "Stale", legends: ["a", "b", "c"], decklistText: "1 Foo" },
      }),
    });
    assert.equal(stalePost.status, 409);
    assert.equal(stalePost.body.code, "COLLECTION_CHANGED");

    // 2. Collection changes mid-evolution on attempt 1 -> optimizer discards obsolete run, retries, posts fresh result
    let mutatedMidEvolve = false;
    const evolveRaceWorker = makeDeterministicWorker(async (req) => {
      if (!mutatedMidEvolve && req.phase === "evolve" && req.attempt === 1) {
        mutatedMidEvolve = true;
        await apiJson(srv.baseUrl, "/api/card", {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({ id: "floor_it", delta: 1 }),
        });
      }
    });

    const race1 = await optimize(srv, evolveRaceWorker);
    const colAfterRace1 = (await apiJson(srv.baseUrl, "/api/collection")).body;
    assert.equal(race1.action, "updated");
    assert.equal(race1.attempts, 2);
    assert.equal(race1.collectionHash, colAfterRace1.sha256);

    const storedAfterRace1 = (await apiJson(srv.baseUrl, "/api/results")).body;
    assert.equal(storedAfterRace1.freshness.status, "current");
    assert.equal(storedAfterRace1.collectionHash, colAfterRace1.sha256);

    // 3. Collection changes during final evaluation on attempt 1 -> discards stale result, retries, posts fresh result
    let mutatedMidFinal = false;
    const finalRaceWorker = makeDeterministicWorker(async (req) => {
      if (!mutatedMidFinal && req.phase === "final" && req.attempt === 1) {
        mutatedMidFinal = true;
        await apiJson(srv.baseUrl, "/api/card", {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({ id: "kiroshi_optics", delta: 1 }),
        });
      }
    });

    const race2 = await optimize(srv, finalRaceWorker, { force: true });
    const colAfterRace2 = (await apiJson(srv.baseUrl, "/api/collection")).body;
    assert.equal(race2.action, "updated");
    assert.equal(race2.attempts, 2);
    assert.equal(race2.collectionHash, colAfterRace2.sha256);

    // 4. Continuous collection changes exceeding maxAttempts -> aborts without writing stale champion
    const alwaysMutatingWorker = makeDeterministicWorker(async (req) => {
      if (req.phase === "evolve" && req.generation === 0) {
        await apiJson(srv.baseUrl, "/api/card", {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({ id: "delamain_cab", delta: 1 }),
        });
      }
    });

    const aborted = await optimize(srv, alwaysMutatingWorker, { force: true, maxAttempts: 2 });
    assert.equal(aborted.action, "aborted");
    assert.equal(aborted.reason, "collection_changed");
    assert.equal(aborted.attempts, 2);

    // Stored result must still reflect stale (NOT overwritten with an intermediate stale champion)
    const afterAbort = (await apiJson(srv.baseUrl, "/api/results")).body;
    assert.equal(afterAbort.freshness.status, "stale");
    assert.equal(afterAbort.champion, null);
  } finally {
    await srv.close();
  }
});

test("UI script updates champion view immediately on card and bulk mutations and hides stale/no-viable-trio champions", async () => {
  const srv = await startTempServer();
  try {
    const scriptMatch = INDEX_HTML.match(/<script>([\s\S]*?)<\/script>/);
    assert.ok(scriptMatch, "Expected inline <script> in public/index.html");
    const inlineScript = scriptMatch[1];

    // Lightweight offline DOM stub sufficient to execute public/index.html's real script
    class MockClassList {
      constructor(el) {
        this.el = el;
        this.set = new Set();
      }
      _sync() {
        this.el._className = [...this.set].join(" ");
      }
      setFromString(str) {
        this.set = new Set(String(str || "").split(/\s+/).filter(Boolean));
        this._sync();
      }
      add(...cls) {
        cls.forEach((c) => this.set.add(c));
        this._sync();
      }
      remove(...cls) {
        cls.forEach((c) => this.set.delete(c));
        this._sync();
      }
      toggle(c, force) {
        const next = force === undefined ? !this.set.has(c) : Boolean(force);
        if (next) this.set.add(c);
        else this.set.delete(c);
        this._sync();
        return next;
      }
      contains(c) {
        return this.set.has(c);
      }
    }

    class MockElement {
      constructor(tag = "div", id = "") {
        this.tagName = tag.toUpperCase();
        this.id = id;
        this._className = "";
        this.classList = new MockClassList(this);
        this.children = [];
        this.dataset = {};
        this.style = {};
        this.attributes = {};
        this._textContent = "";
        this._innerHTML = "";
        this.value = "";
        this.disabled = false;
        this.onclick = null;
        this.listeners = {};
      }
      get className() {
        return this._className;
      }
      set className(val) {
        this.classList.setFromString(val);
      }
      get textContent() {
        return this._textContent;
      }
      set textContent(val) {
        this._textContent = String(val ?? "");
      }
      get innerHTML() {
        return this._innerHTML;
      }
      set innerHTML(val) {
        this._innerHTML = String(val ?? "");
        this.children = [];
      }
      appendChild(child) {
        if (child && child.isFragment) {
          this.children.push(...child.children);
        } else if (child) {
          this.children.push(child);
        }
        return child;
      }
      setAttribute(k, v) {
        this.attributes[k] = String(v);
      }
      addEventListener(evt, fn) {
        (this.listeners[evt] ||= []).push(fn);
      }
      querySelector(sel) {
        const cls = sel.startsWith(".") ? sel.slice(1) : null;
        if (cls) {
          for (const child of this.children) {
            if (child.classList.contains(cls)) return child;
            const nested = child.querySelector(sel);
            if (nested) return nested;
          }
          // Return an ephemeral placeholder for innerHTML-created subelements
          const placeholder = new MockElement("span");
          placeholder.className = cls;
          this.children.push(placeholder);
          return placeholder;
        }
        return null;
      }
      showModal() {}
      close() {}
    }

    const ids = [
      "toast",
      "stat-legends",
      "stat-main",
      "stat-showing",
      "color-filters",
      "type-filters",
      "owned-filters",
      "card-grid",
      "search",
      "tab-binder",
      "tab-champion",
      "tab-champion-dot",
      "view-binder",
      "view-champion",
      "results-header",
      "results-status",
      "results-title",
      "results-summary",
      "results-meta",
      "results-decklist",
      "champion-visual",
      "btn-copy-deck",
      "btn-toggle-raw",
      "btn-export-json",
      "btn-export-txt",
      "inspect-dialog",
      "inspect-name",
      "inspect-img",
      "inspect-pills",
      "inspect-text",
      "inspect-count",
      "inspect-link",
      "btn-inspect-close",
      "inspect-dec",
      "inspect-inc",
      "bulk-dialog",
      "btn-bulk",
      "btn-bulk-cancel",
      "btn-bulk-submit",
      "bulk-text",
      "bulk-feedback",
    ];
    const byId = new Map(ids.map((id) => [id, new MockElement("div", id)]));

    const mockDocument = {
      hidden: true,
      getElementById(id) {
        if (!byId.has(id)) byId.set(id, new MockElement("div", id));
        return byId.get(id);
      },
      createElement(tag) {
        return new MockElement(tag);
      },
      createDocumentFragment() {
        return {
          isFragment: true,
          children: [],
          appendChild(c) {
            this.children.push(c);
            return c;
          },
        };
      },
      querySelector() {
        return null;
      },
      querySelectorAll(sel) {
        if (sel === "#card-grid .binder-card") {
          return byId.get("card-grid").children;
        }
        return [];
      },
    };

    const intervals = [];
    const cardsReady = Promise.withResolvers();
    const startupCalls = [];
    const context = {
      AbortSignal,
      document: mockDocument,
      CSS: { escape: (s) => String(s) },
      navigator: { clipboard: { writeText: async () => {} } },
      URL: { createObjectURL: () => "", revokeObjectURL: () => {} },
      Blob: class {},
      setTimeout,
      clearTimeout,
      setInterval: (fn) => {
        intervals.push(fn);
        return intervals.length;
      },
      clearInterval: () => {},
      console,
      fetch: async (url, init) => {
        startupCalls.push(url);
        if (url === "/api/cards") await cardsReady.promise;
        // Keep completely offline: stub /api/art instead of hitting netdeck.gg
        if (String(url).startsWith("/api/art")) {
          return { ok: true, status: 200, json: async () => ({ urls: {}, count: 0 }) };
        }
        return fetch(`${srv.baseUrl}${url}`, init);
      },
    };

    const loading = vm.runInNewContext(
      inlineScript.replace("    inOrder(init)", "globalThis.__testHooks = { state, adjustCard, setTab, refreshResults }; inOrder(init)"),
      context,
    );
    const earlyEdit = context.__testHooks.adjustCard("floor_it", 1);
    await Promise.resolve();
    assert.deepEqual(startupCalls, ["/api/cards", "/api/snapshot"]);
    cardsReady.resolve();
    await Promise.all([loading, earlyEdit]);
    assert.equal(byId.get("results-status").textContent, "Stale");
    await context.__testHooks.adjustCard("floor_it", -1);

    // Initial state: legacy seed report clearly badged as Legacy Report
    assert.equal(byId.get("results-status").textContent, "Legacy Report");
    assert.ok(byId.get("champion-visual").children.length > 0);
    assert.equal(byId.get("btn-copy-deck").disabled, false);

    // Hold an edit open while a bulk write and Champion refresh are requested.
    const realFetch = context.fetch;
    const started = Promise.withResolvers();
    const resume = Promise.withResolvers();
    const calls = [];
    context.fetch = async (url, init) => {
      calls.push(url);
      if (url === "/api/card") {
        started.resolve();
        await resume.promise;
      }
      return realFetch(url, init);
    };
    const edit = context.__testHooks.adjustCard("floor_it", 1);
    await started.promise;
    byId.get("bulk-text").value = "1 Delamain Cab";
    const bulk = byId.get("btn-bulk-submit").onclick();
    byId.get("bulk-text").value = "New unsent draft";
    const refresh = context.__testHooks.refreshResults();
    await Promise.resolve();
    assert.deepEqual(calls, ["/api/card"]);
    resume.resolve();
    await Promise.all([edit, bulk, refresh]);
    assert.deepEqual(calls, ["/api/card", "/api/bulk-add", "/api/snapshot"]);
    assert.equal(byId.get("bulk-text").value, "New unsent draft");
    context.fetch = realFetch;
    assert.equal(byId.get("results-status").textContent, "Stale");
    assert.equal(byId.get("champion-visual").children.length, 0);
    assert.equal(byId.get("results-decklist").textContent, "");
    assert.equal(byId.get("btn-copy-deck").disabled, true);

    // A stalled response body must release the queue when its deadline expires.
    const deadline = new AbortController();
    context.AbortSignal = { timeout: () => deadline.signal };
    const reading = Promise.withResolvers();
    context.fetch = (url, init) => url !== "/api/snapshot" ? realFetch(url, init) : {
      ok: true,
      json() {
        reading.resolve();
        return new Promise((_, reject) => init.signal.addEventListener("abort", () => reject(init.signal.reason)));
      },
    };
    const stalled = context.__testHooks.refreshResults();
    await reading.promise;
    const queued = context.__testHooks.adjustCard("floor_it", 1);
    deadline.abort();
    await Promise.all([stalled, queued]);
    assert.match(byId.get("toast").textContent, /Could not refresh/);
    context.AbortSignal = AbortSignal;
    context.fetch = realFetch;

    // Simulate another client editing the Binder before the tab refresh.
    const remote = await apiJson(srv.baseUrl, "/api/card", {
      method: "POST", body: JSON.stringify({ id: "floor_it", count: 19 }),
    });
    await context.__testHooks.refreshResults();
    assert.equal(context.__testHooks.state.counts.floor_it, 19);
    assert.equal(context.__testHooks.state.collection.sha256, remote.body.collection.sha256);

    // Optimize in background, then switch to Champion tab -> UI refreshes to Current
    const worker = makeDeterministicWorker();
    await optimize(srv, worker);
    await context.__testHooks.setTab("champion");
    assert.equal(byId.get("results-status").textContent, "Current");
    assert.ok(byId.get("champion-visual").children.length > 0);
    assert.equal(byId.get("btn-copy-deck").disabled, false);

    // Bulk add mutation -> UI immediately updates to Stale & hides outdated champion
    byId.get("bulk-text").value = "1 Delamain Cab";
    await byId.get("btn-bulk-submit").onclick();
    assert.equal(byId.get("results-status").textContent, "Stale");
    assert.equal(byId.get("champion-visual").children.length, 0);
    assert.equal(byId.get("btn-copy-deck").disabled, true);

    // Clear Legends -> optimize no_viable_trio -> refresh UI -> shows No Viable Trio and empty visual grid
    const col = (await apiJson(srv.baseUrl, "/api/collection")).body;
    for (const id of Object.keys(col.collectionLegends)) {
      await apiJson(srv.baseUrl, "/api/card", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ id, count: 0 }),
      });
    }
    await optimize(srv, worker);
    await context.__testHooks.refreshResults();
    assert.equal(byId.get("results-status").textContent, "No Viable Trio");
    assert.equal(byId.get("champion-visual").children.length, 0);
    assert.equal(byId.get("btn-copy-deck").disabled, true);
  } finally {
    await srv.close();
  }
});

test("evaluateResultsFreshness rejects inconsistent or incomplete modern reports", () => {
  const cardsHash = hashJsonData(CARDS);
  const opponentsHash = hashJsonData(OPPONENTS);
  const collectionHash = "a".repeat(64);
  const fingerprint = computeOptimizationFingerprint({
    optimizerVersion: OPTIMIZER_VERSION,
    collectionHash,
    simSettings: TINY_SIM_SETTINGS,
    cardsHash,
    opponentsHash,
  });

  // status: "ok" without champion is unusable/stale
  const badOk = {
    status: "ok",
    collectionHash,
    fingerprint,
    optimizerVersion: OPTIMIZER_VERSION,
    simSettings: TINY_SIM_SETTINGS,
    cardsHash,
    opponentsHash,
    champion: null,
  };
  assert.equal(
    evaluateResultsFreshness(badOk, {
      collectionHash,
      optimizerVersion: OPTIMIZER_VERSION,
      cardsHash,
      opponentsHash,
    }).status,
    "stale",
  );
  assert.equal(
    isStoredResultUsableForRun(badOk, {
      collectionHash,
      simSettings: TINY_SIM_SETTINGS,
      optimizerVersion: OPTIMIZER_VERSION,
      cardsHash,
      opponentsHash,
    }),
    false,
  );

  // status: "no_viable_trio" that unexpectedly contains a champion is unusable/stale
  const badNoTrio = {
    status: "no_viable_trio",
    collectionHash,
    fingerprint,
    optimizerVersion: OPTIMIZER_VERSION,
    simSettings: TINY_SIM_SETTINGS,
    cardsHash,
    opponentsHash,
    champion: { name: "Oops", legends: ["a", "b", "c"], decklistText: "1 Foo" },
  };
  assert.equal(
    evaluateResultsFreshness(badNoTrio, {
      trios: [],
      collectionHash,
      optimizerVersion: OPTIMIZER_VERSION,
      cardsHash,
      opponentsHash,
    }).status,
    "stale",
  );
});

test("a failed bootstrap can retry the seed without reviving deleted reports", (t) => {
  const dataDir = mkdtempSync(path.join(os.tmpdir(), "seed-retry-"));
  t.after(() => rmSync(dataDir, { recursive: true, force: true }));
  const options = { dataDir, bundledDataDir: dataDir, cards: CARDS };
  const seed = path.join(dataDir, "initial-results.json");
  writeFileSync(seed, "{");
  assert.throws(() => createAppServer(options), SyntaxError);
  assert.equal(existsSync(path.join(dataDir, "collection.json")), false);
  writeFileSync(seed, '{"collectionHash":"initial-seed"}');
  const { resultsFile } = createAppServer(options);
  assert.equal(JSON.parse(readFileSync(resultsFile)).collectionHash, "initial-seed");
  unlinkSync(resultsFile);
  createAppServer(options);
  assert.equal(existsSync(resultsFile), false);
});

test("CLI exits unsuccessfully after exhausting publication retries", async (t) => {
  let attempts = 0;
  const tracker = createServer((req, res) => {
    if (req.method === "POST") {
      attempts++;
      res.writeHead(409).end();
    } else {
      res.end(JSON.stringify({ sha256: "a".repeat(64) }));
    }
  });
  await new Promise(resolve => tracker.listen(0, "127.0.0.1", resolve));
  t.after(() => tracker.close());
  await assert.rejects(promisify(execFile)(process.execPath, [path.join(APP_ROOT, "sim/auto-optimize.mjs")], {
    env: { ...process.env, TRACKER_URL: `http://127.0.0.1:${tracker.address().port}`, SIM_MAX_ATTEMPTS: "2", SIM_BOT: "medium" },
  }), { code: 1, stdout: /discarded stale results/ });
  assert.equal(attempts, 2);
});
