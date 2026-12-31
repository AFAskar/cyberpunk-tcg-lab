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
import { fileURLToPath } from "node:url";

import {
  OPTIMIZER_VERSION,
  buildTrioPool,
  computeOptimizationFingerprint,
  evaluateResultsFreshness,
  formatDecklist,
  getViableTrios,
  hasViableTrio,
  hashJsonData,
} from "../src/freshness.mjs";
import { createAppServer } from "../src/server.mjs";
import { runAutoOptimize } from "../sim/auto-optimize.mjs";
import { createSyncController, describeResultsView } from "../public/ui-sync.mjs";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const APP_ROOT = path.resolve(__dirname, "..");
const CARDS = JSON.parse(readFileSync(path.join(APP_ROOT, "data/cards.json"), "utf8"));
const OPPONENTS = JSON.parse(readFileSync(path.join(APP_ROOT, "sim/opponents-11.json"), "utf8"));
const CARD_BY_ID = new Map(CARDS.map((c) => [c.id, c]));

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
    if (onCall) await onCall(req, calls);
    const results = req.decks.map((deck, idx) => {
      const games = req.gamesPerOpp * req.opponents.length;
      const wins = Math.max(0, Math.min(games, games - (idx % Math.max(1, games))));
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
  workerFn.getCalls = () => calls;
  workerFn.resetCalls = () => {
    calls = 0;
  };
  return workerFn;
}

async function startTempServer(t, options = {}) {
  const dataDir = options.dataDir || mkdtempSync(path.join(os.tmpdir(), "cp-tcg-test-"));
  const ownTempDir = !options.dataDir;
  const app = createAppServer({ ...options, dataDir });
  await new Promise((resolve) => app.server.listen(0, "127.0.0.1", resolve));
  const baseUrl = `http://127.0.0.1:${app.server.address().port}`;
  const close = async () => {
    await new Promise((resolve) => app.server.close(resolve));
    if (ownTempDir) rmSync(dataDir, { recursive: true, force: true });
  };
  if (t) t.after(close);
  return { ...app, baseUrl, close };
}

async function apiJson(baseUrl, pathname, payload, method = payload === undefined ? "GET" : "POST") {
  const init = { method };
  if (payload !== undefined) {
    init.headers = { "Content-Type": "application/json" };
    init.body = JSON.stringify(payload);
  }
  const res = await fetch(`${baseUrl}${pathname}`, init);
  return { status: res.status, ok: res.ok, body: await res.json() };
}

test("computeOptimizationFingerprint is deterministic and sensitive to all relevant inputs (excluding threads)", () => {
  const base = {
    optimizerVersion: OPTIMIZER_VERSION,
    collectionHash: "a".repeat(64),
    simSettings: { ...TINY_SIM_SETTINGS },
    cardsHash: hashJsonData(CARDS),
    opponentsHash: hashJsonData(OPPONENTS),
  };

  const fpBase = computeOptimizationFingerprint(base);
  assert.equal(
    fpBase,
    computeOptimizationFingerprint({
      ...base,
      simSettings: {
        finalGamesPerOpp: TINY_SIM_SETTINGS.finalGamesPerOpp,
        gamesPerOpp: TINY_SIM_SETTINGS.gamesPerOpp,
        generations: TINY_SIM_SETTINGS.generations,
        population: TINY_SIM_SETTINGS.population,
        bot: TINY_SIM_SETTINGS.bot,
        threads: 8,
      },
    }),
  );

  for (const override of [
    { collectionHash: "b".repeat(64) },
    { optimizerVersion: "999" },
    { cardsHash: "c".repeat(64) },
    { opponentsHash: "d".repeat(64) },
    { simSettings: { ...TINY_SIM_SETTINGS, bot: "hard-main" } },
    { simSettings: { ...TINY_SIM_SETTINGS, population: 6 } },
    { simSettings: { ...TINY_SIM_SETTINGS, generations: 3 } },
    { simSettings: { ...TINY_SIM_SETTINGS, gamesPerOpp: 2 } },
    { simSettings: { ...TINY_SIM_SETTINGS, finalGamesPerOpp: 5 } },
  ]) {
    assert.notEqual(fpBase, computeOptimizationFingerprint({ ...base, ...override }));
  }
});

test("hasViableTrio and buildTrioPool match getViableTrios across color and copy-cap edge cases", () => {
  const byColor = (type, color) => CARDS.filter((c) => c.type === type && c.color === color);
  const blueL = byColor("Legend", "Blue");
  const redL = byColor("Legend", "Red");
  const greenL = byColor("Legend", "Green");
  const mainCounts = (cards, qty) => Object.fromEntries(cards.map((c) => [c.id, qty]));

  const cases = [
    // Duplicate copies of fewer than 3 distinct legends -> false
    { legends: { [blueL[0].id]: 3, [blueL[1].id]: 2 }, main: mainCounts(byColor("Unit", "Blue"), 3), expected: false },
    // 3 Blue legends, 39 capped Blue cards (4th copy doesn't count) + off-color Red cards -> false
    {
      legends: { [blueL[0].id]: 1, [blueL[1].id]: 1, [blueL[2].id]: 1 },
      main: { ...mainCounts(byColor("Unit", "Blue").slice(0, 13), 5), ...mainCounts(byColor("Unit", "Red"), 3) },
      expected: false,
    },
    // 3 Blue legends, 40 Blue cards -> true
    {
      legends: { [blueL[0].id]: 1, [blueL[1].id]: 1, [blueL[2].id]: 1 },
      main: mainCounts([...byColor("Unit", "Blue"), ...byColor("Gear", "Blue")].slice(0, 14), 3),
      expected: true,
    },
    // 2 Blue + 1 Red legends, 21 Blue + 21 Red main cards -> true (2-color union)
    {
      legends: { [blueL[0].id]: 1, [blueL[1].id]: 1, [redL[0].id]: 1 },
      main: {
        ...mainCounts(byColor("Unit", "Blue").slice(0, 7), 3),
        ...mainCounts(byColor("Unit", "Red").slice(0, 7), 3),
      },
      expected: true,
    },
    // 1 Blue + 1 Red + 1 Green legends, 15 each -> true (3-color union)
    {
      legends: { [blueL[0].id]: 1, [redL[0].id]: 1, [greenL[0].id]: 1 },
      main: {
        ...mainCounts(byColor("Unit", "Blue").slice(0, 5), 3),
        ...mainCounts(byColor("Unit", "Red").slice(0, 5), 3),
        ...mainCounts(byColor("Unit", "Green").slice(0, 5), 3),
      },
      expected: true,
    },
  ];

  for (const c of cases) {
    const trios = getViableTrios(c.legends, c.main, CARD_BY_ID);
    assert.equal(hasViableTrio(c.legends, c.main, CARD_BY_ID), c.expected);
    assert.equal(trios.length > 0, c.expected);
    if (trios.length > 0) {
      const built = buildTrioPool(trios[0].legends, c.main, CARD_BY_ID);
      assert.deepEqual(built.pool, trios[0].pool);
      assert.equal(built.total, trios[0].total);
    }
  }
});

test("legacy seed upgrades on optimize, ignores last-sim-hash.txt, validates decks, skips when fresh, and honors force", async (t) => {
  const srv = await startTempServer(t);
  const col = (await apiJson(srv.baseUrl, "/api/collection")).body;
  const initialRes = (await apiJson(srv.baseUrl, "/api/results")).body;

  assert.equal(initialRes.status, "legacy");
  assert.equal(initialRes.freshness.status, "legacy");
  assert.equal(initialRes.freshness.isLegacy, true);
  assert.equal(initialRes.freshness.isCurrent, false);
  assert.ok(initialRes.champion?.decklistText);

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

  // Reject unsupported bot and forged no_viable_trio when viable trios exist
  const unsupported = structuredClone(afterRun1);
  unsupported.simSettings.bot = "unknown";
  unsupported.fingerprint = computeOptimizationFingerprint(unsupported);
  assert.equal((await apiJson(srv.baseUrl, "/api/results", unsupported)).status, 422);

  const forgedNoTrio = {
    ...afterRun1,
    status: "no_viable_trio",
    champion: null,
    topDecks: [],
  };
  assert.equal((await apiJson(srv.baseUrl, "/api/results", forgedNoTrio)).status, 422);
  assert.equal((await apiJson(srv.baseUrl, "/api/results")).body.fingerprint, run1.fingerprint);

  // Tampered deck exceeding copy cap or invalid legends/decklist is stale and recomputed
  for (const mutate of [
    (r) => r.champion.main.fill(r.champion.main[0]),
    (r) => {
      r.champion.legends = [r.champion.legends[0], r.champion.legends[0], r.champion.legends[1]];
    },
    (r) => {
      r.champion.legends = [null, null, null];
      r.champion.decklistText = "garbage";
    },
    ({ champion }) => {
      champion.name = "Test\n99 Delamain Cab";
      champion.decklistText = formatDecklist(champion.name, champion.legends, champion.main, CARD_BY_ID);
    },
  ]) {
    const tampered = structuredClone(afterRun1);
    mutate(tampered);
    assert.equal((await apiJson(srv.baseUrl, "/api/results", tampered)).status, 422);
    writeFileSync(srv.resultsFile, JSON.stringify(tampered));
    assert.equal((await apiJson(srv.baseUrl, "/api/results")).body.status, "stale");
  }
  assert.equal((await optimize(srv, worker)).action, "updated");

  // Same inputs with different threads skips; force recomputes; never creates last-sim-hash.txt
  worker.resetCalls();
  const run2 = await optimize(srv, worker, { threads: 4 });
  assert.equal(run2.action, "skipped");
  assert.equal(worker.getCalls(), 0);

  const runForced = await optimize(srv, worker, { force: true, threads: 1 });
  assert.equal(runForced.action, "updated");
  assert.ok(worker.getCalls() > 0);

  unlinkSync(legacyHashFile);
  await optimize(srv, worker, { force: true, threads: 1 });
  assert.equal(existsSync(legacyHashFile), false);
});

test("missing results, corrupt results, and sim settings changes recompute", async (t) => {
  const srv = await startTempServer(t);
  const worker = makeDeterministicWorker();
  assert.equal((await optimize(srv, worker)).action, "updated");

  // Deleted latest-results.json must not resurrect initial-results.json
  unlinkSync(srv.resultsFile);
  const missingRes = (await apiJson(srv.baseUrl, "/api/results")).body;
  assert.equal(missingRes.empty, true);
  assert.equal(missingRes.status, "missing");
  assert.equal(missingRes.champion, null);

  worker.resetCalls();
  assert.equal((await optimize(srv, worker)).action, "updated");
  assert.ok(worker.getCalls() > 0);

  // Corrupt JSON returns 200 missing and recomputes
  writeFileSync(srv.resultsFile, "{corrupt json", "utf8");
  const corruptResp = await apiJson(srv.baseUrl, "/api/results");
  assert.equal(corruptResp.status, 200);
  assert.equal(corruptResp.body.freshness.status, "missing");

  worker.resetCalls();
  assert.equal((await optimize(srv, worker)).action, "updated");
  assert.ok(worker.getCalls() > 0);

  for (const [key, nextVal] of [
    ["bot", "hard-main"],
    ["population", 5],
    ["generations", 3],
    ["gamesPerOpp", 2],
    ["finalGamesPerOpp", 3],
  ]) {
    const nextSettings = { ...TINY_SIM_SETTINGS, [key]: nextVal };
    worker.resetCalls();
    assert.equal((await optimize(srv, worker, { simSettings: nextSettings })).action, "updated");
    assert.ok(worker.getCalls() > 0);

    worker.resetCalls();
    assert.equal((await optimize(srv, worker, { simSettings: nextSettings })).action, "skipped");
    assert.equal(worker.getCalls(), 0);
  }
});

test("version, cards, or opponents changes invalidate stored results as stale", async (t) => {
  const dataDir = mkdtempSync(path.join(os.tmpdir(), "cp-tcg-ver-"));
  t.after(() => rmSync(dataDir, { recursive: true, force: true }));
  const worker = makeDeterministicWorker();

  const srv1 = await startTempServer(null, { dataDir, optimizerVersion: "2" });
  try {
    assert.equal((await optimize(srv1, worker, { optimizerVersion: "2" })).action, "updated");
  } finally {
    await srv1.close();
  }

  const srv2 = await startTempServer(null, { dataDir, optimizerVersion: "3" });
  try {
    const before = (await apiJson(srv2.baseUrl, "/api/results")).body;
    assert.equal(before.freshness.status, "stale");
    assert.equal(before.champion, null);

    worker.resetCalls();
    const r2 = await optimize(srv2, worker, { optimizerVersion: "3" });
    assert.equal(r2.action, "updated");
    assert.ok(worker.getCalls() > 0);

    // Mismatched opponentsHash recomputes and server rejects with 422 without clobbering
    worker.resetCalls();
    await assert.rejects(
      optimize(srv2, worker, { optimizerVersion: "3", opponents: OPPONENTS.slice(0, -1) }),
      /HTTP 422/,
    );
    assert.ok(worker.getCalls() > 0);
    assert.equal((await apiJson(srv2.baseUrl, "/api/results")).body.fingerprint, r2.fingerprint);
  } finally {
    await srv2.close();
  }

  const modifiedCards = CARDS.map((c, idx) => (idx === 0 ? { ...c, text: `${c.text} (errata)` } : c));
  const srv3 = await startTempServer(null, { dataDir, optimizerVersion: "3", cards: modifiedCards });
  try {
    const res = (await apiJson(srv3.baseUrl, "/api/results")).body;
    assert.equal(res.freshness.status, "stale");
    assert.equal(res.champion, null);
  } finally {
    await srv3.close();
  }
});

test("stale, revert, no-viable-trio (with empty POST body), and recovery", async (t) => {
  const srv = await startTempServer(t);
  const worker = makeDeterministicWorker();
  assert.equal((await optimize(srv, worker)).action, "updated");

  const addResp = await apiJson(srv.baseUrl, "/api/card", { id: "floor_it", delta: 1 });
  assert.equal(addResp.body.results.freshness.status, "stale");
  assert.equal(addResp.body.results.champion, null);
  assert.deepEqual(addResp.body.results.topDecks, []);

  const revertResp = await apiJson(srv.baseUrl, "/api/card", { id: "floor_it", delta: -1 });
  assert.equal(revertResp.body.results.freshness.status, "current");
  assert.ok(revertResp.body.results.champion?.decklistText);

  const col = (await apiJson(srv.baseUrl, "/api/collection")).body;
  const legendIds = Object.keys(col.collectionLegends);
  for (const id of legendIds.slice(0, legendIds.length - 2)) {
    const r = await apiJson(srv.baseUrl, "/api/card", { id, count: 0 });
    assert.equal(r.body.results.freshness.status, "stale");
    assert.equal(r.body.results.champion, null);
  }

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
  assert.equal(noTrioStored.freshness.isCurrent, true);
  assert.equal(noTrioStored.champion, null);

  assert.equal((await optimize(srv, worker)).action, "skipped");

  const restoreLegend = CARDS.find((c) => c.id === legendIds[0]);
  const bulkResp = await apiJson(srv.baseUrl, "/api/bulk-add", { text: `1 ${restoreLegend.displayName}` });
  assert.equal(bulkResp.body.results.freshness.status, "stale");
  assert.equal(bulkResp.body.results.champion, null);

  const recovered = await optimize(srv, worker);
  assert.equal(recovered.action, "updated");
  assert.equal(recovered.status, "ok");
  assert.ok(recovered.report.champion?.decklistText);
});

test("legacy pre-fingerprint report with real collectionHash toggles stale/legacy cleanly on edit/undo", async (t) => {
  const srv = await startTempServer(t);
  const col = (await apiJson(srv.baseUrl, "/api/collection")).body;
  writeFileSync(
    srv.resultsFile,
    JSON.stringify({
      generatedAt: "2026-12-05T00:00:00.000Z",
      collectionHash: col.sha256,
      summary: "Legacy auto-optimized champion",
      champion: {
        name: "Legacy Champ",
        legends: [
          "jackie_welles_pour_one_out_for_me",
          "v_corporate_exile",
          "viktor_vektor_sit_down_and_relax",
        ],
        decklistText: "# Legacy Champ\n\n// Legends (3)\n1 Jackie Welles: Pour One Out For Me",
      },
      topDecks: [],
    }),
  );

  const resMatching = (await apiJson(srv.baseUrl, "/api/results")).body;
  assert.equal(resMatching.status, "legacy");
  assert.equal(resMatching.freshness.isLegacy, true);
  assert.equal(resMatching.champion.name, "Legacy Champ");

  const mutated = await apiJson(srv.baseUrl, "/api/card", { id: "delamain_cab", delta: 1 });
  assert.equal(mutated.body.results.freshness.status, "stale");
  assert.equal(mutated.body.results.freshness.isLegacy, true);
  assert.equal(mutated.body.results.champion, null);

  const undone = await apiJson(srv.baseUrl, "/api/card", { id: "delamain_cab", delta: -1 });
  assert.equal(undone.body.results.freshness.status, "legacy");
  assert.equal(undone.body.results.champion.name, "Legacy Champ");
});

test("handles concurrent collection changes (400/409 guards, mid-evolution, mid-final, max-attempts abort)", async (t) => {
  const srv = await startTempServer(t);

  assert.equal((await apiJson(srv.baseUrl, "/api/results", { status: "ok" })).status, 400);
  const stalePost = await apiJson(srv.baseUrl, "/api/results", {
    status: "ok",
    collectionHash: "0".repeat(64),
    champion: { name: "Stale", legends: ["a", "b", "c"], decklistText: "1 Foo" },
  });
  assert.equal(stalePost.status, 409);
  assert.equal(stalePost.body.code, "COLLECTION_CHANGED");

  let mutatedMidEvolve = false;
  const race1 = await optimize(
    srv,
    makeDeterministicWorker(async (req) => {
      if (!mutatedMidEvolve && req.phase === "evolve" && req.attempt === 1) {
        mutatedMidEvolve = true;
        await apiJson(srv.baseUrl, "/api/card", { id: "floor_it", delta: 1 });
      }
    }),
  );
  const col1 = (await apiJson(srv.baseUrl, "/api/collection")).body;
  assert.equal(race1.action, "updated");
  assert.equal(race1.attempts, 2);
  assert.equal(race1.collectionHash, col1.sha256);

  let mutatedMidFinal = false;
  const race2 = await optimize(
    srv,
    makeDeterministicWorker(async (req) => {
      if (!mutatedMidFinal && req.phase === "final" && req.attempt === 1) {
        mutatedMidFinal = true;
        await apiJson(srv.baseUrl, "/api/card", { id: "kiroshi_optics", delta: 1 });
      }
    }),
    { force: true },
  );
  assert.equal(race2.action, "updated");
  assert.equal(race2.attempts, 2);

  const aborted = await optimize(
    srv,
    makeDeterministicWorker(async (req) => {
      if (req.phase === "evolve" && req.generation === 0) {
        await apiJson(srv.baseUrl, "/api/card", { id: "delamain_cab", delta: 1 });
      }
    }),
    { force: true, maxAttempts: 2 },
  );
  assert.equal(aborted.action, "aborted");
  assert.equal(aborted.reason, "collection_changed");
  assert.equal(aborted.attempts, 2);

  const afterAbort = (await apiJson(srv.baseUrl, "/api/results")).body;
  assert.equal(afterAbort.freshness.status, "stale");
  assert.equal(afterAbort.champion, null);
});

test("UI sync controller serializes startup, edits, bulk drafts, delayed refresh, aborted body, and status views", async (t) => {
  const srv = await startTempServer(t);

  // Verify server serves index.html and /ui-sync.mjs module
  const htmlRes = await fetch(`${srv.baseUrl}/`);
  assert.equal(htmlRes.status, 200);
  assert.match(await htmlRes.text(), /from "\.\/ui-sync\.mjs"/);
  const modRes = await fetch(`${srv.baseUrl}/ui-sync.mjs`);
  assert.equal(modRes.status, 200);
  assert.match(modRes.headers.get("content-type"), /text\/javascript/);

  const state = { cards: [], counts: {}, collection: null, results: null };
  const toasts = [];
  let bulkDraft = "";
  let fetchHandler = (url, init) => fetch(`${srv.baseUrl}${url}`, init);
  let signalFactory = (ms) => AbortSignal.timeout(ms);

  const sync = createSyncController({
    state,
    fetchImpl: (url, init) => fetchHandler(url, init),
    timeoutSignal: (ms) => signalFactory(ms),
    onToast: (msg) => toasts.push(msg),
    clearBulkIfUnchanged: (text) => {
      if (bulkDraft === text) bulkDraft = "";
    },
  });

  // 1. Early edit queues behind slow startup /api/cards
  const cardsReady = Promise.withResolvers();
  const startupCalls = [];
  const baseFetch = fetchHandler;
  fetchHandler = async (url, init) => {
    startupCalls.push(url);
    if (url === "/api/cards") await cardsReady.promise;
    return baseFetch(url, init);
  };
  const loading = sync.loadInitial();
  const earlyEdit = sync.adjustCard("floor_it", 1);
  await Promise.resolve();
  assert.deepEqual(startupCalls, ["/api/cards", "/api/snapshot"]);
  cardsReady.resolve();
  await Promise.all([loading, earlyEdit]);
  assert.equal(describeResultsView(state.results).badge, "Stale");

  // Undo restores Legacy Report view
  fetchHandler = baseFetch;
  await sync.adjustCard("floor_it", -1);
  const legacyView = describeResultsView(state.results);
  assert.equal(legacyView.badge, "Legacy Report");
  assert.equal(legacyView.hasChampion, true);
  assert.ok(legacyView.decklistText.length > 0);

  // 2. Held edit serializes bulk write + refresh and preserves modified unsent draft
  const cardStarted = Promise.withResolvers();
  const resumeCard = Promise.withResolvers();
  const calls = [];
  fetchHandler = async (url, init) => {
    calls.push(url);
    if (url === "/api/card") {
      cardStarted.resolve();
      await resumeCard.promise;
    }
    return baseFetch(url, init);
  };
  const edit = sync.adjustCard("floor_it", 1);
  await cardStarted.promise;
  bulkDraft = "1 Delamain Cab";
  const bulk = sync.submitBulk(bulkDraft);
  bulkDraft = "New unsent draft";
  const refresh = sync.refreshResults();
  await Promise.resolve();
  assert.deepEqual(calls, ["/api/card"]);
  resumeCard.resolve();
  await Promise.all([edit, bulk, refresh]);
  assert.deepEqual(calls, ["/api/card", "/api/bulk-add", "/api/snapshot"]);
  assert.equal(bulkDraft, "New unsent draft");
  const staleView = describeResultsView(state.results);
  assert.equal(staleView.badge, "Stale");
  assert.equal(staleView.hasChampion, false);
  assert.equal(staleView.decklistText, "");

  // 3. Delayed refresh cannot overwrite a subsequent edit queued behind it
  const snapStarted = Promise.withResolvers();
  const resumeSnap = Promise.withResolvers();
  fetchHandler = async (url, init) => {
    if (url === "/api/snapshot") {
      snapStarted.resolve();
      await resumeSnap.promise;
    }
    return baseFetch(url, init);
  };
  const beforeCount = state.counts.floor_it || 0;
  const slowRefresh = sync.refreshResults();
  await snapStarted.promise;
  const editAfterRefresh = sync.adjustCard("floor_it", 1);
  resumeSnap.resolve();
  await Promise.all([slowRefresh, editAfterRefresh]);
  assert.equal(state.counts.floor_it, beforeCount + 1);

  // 4. Stalled/aborted response body releases the queue and reports refresh error
  const deadline = new AbortController();
  signalFactory = (ms) => deadline.signal.aborted ? AbortSignal.timeout(ms) : deadline.signal;
  const reading = Promise.withResolvers();
  fetchHandler = (url, init) =>
    url !== "/api/snapshot"
      ? baseFetch(url, init)
      : {
          ok: true,
          json() {
            reading.resolve();
            return new Promise((_, reject) =>
              init.signal.addEventListener("abort", () => reject(init.signal.reason)),
            );
          },
        };
  const stalled = sync.refreshResults();
  await reading.promise;
  const queuedEdit = sync.adjustCard("floor_it", 1);
  deadline.abort();
  await Promise.all([stalled, queuedEdit]);
  assert.match(toasts.at(-1), /Could not refresh/);
  assert.equal(state.counts.floor_it, beforeCount + 2);
  signalFactory = (ms) => AbortSignal.timeout(ms);
  fetchHandler = baseFetch;

  // Writes share the same deadline, including the time spent reading a response.
  fetchHandler = async (url, init) => {
    assert.ok(init.signal instanceof AbortSignal);
    return baseFetch(url, init);
  };
  await sync.adjustCard("floor_it", 1);
  assert.equal(state.counts.floor_it, beforeCount + 3);
  fetchHandler = baseFetch;

  // 5. External edit is picked up by refreshResults
  const remote = await apiJson(srv.baseUrl, "/api/card", { id: "floor_it", count: 19 });
  await sync.refreshResults();
  assert.equal(state.counts.floor_it, 19);
  assert.equal(state.collection.sha256, remote.body.collection.sha256);

  // 6. Background optimize -> refresh shows Current; bulk add flips to Stale and clears unchanged draft
  const worker = makeDeterministicWorker();
  await optimize(srv, worker);
  await sync.refreshResults();
  const currentView = describeResultsView(state.results);
  assert.equal(currentView.badge, "Current");
  assert.equal(currentView.hasChampion, true);
  assert.ok(currentView.decklistText.length > 0);

  bulkDraft = "1 Delamain Cab";
  await sync.submitBulk(bulkDraft);
  assert.equal(bulkDraft, "");
  assert.equal(describeResultsView(state.results).badge, "Stale");
  assert.equal(describeResultsView(state.results).hasChampion, false);

  // 7. No viable trio -> optimize -> refresh shows No Viable Trio
  for (const id of Object.keys(state.collection.collectionLegends)) {
    await apiJson(srv.baseUrl, "/api/card", { id, count: 0 });
  }
  await optimize(srv, worker);
  await sync.refreshResults();
  const noTrioView = describeResultsView(state.results);
  assert.equal(noTrioView.badge, "No Viable Trio");
  assert.equal(noTrioView.hasChampion, false);
  assert.equal(noTrioView.decklistText, "");

  // 8. Failed /api/card edit rolls back optimistic count and surfaces toast
  const prevCount = state.counts.floor_it || 0;
  fetchHandler = async () => ({ ok: false, status: 500, json: async () => ({ error: "boom" }) });
  await sync.adjustCard("floor_it", 1);
  assert.equal(state.counts.floor_it || 0, prevCount);
  assert.match(toasts.at(-1), /boom/);
});

test("lost write responses reconcile counts before the next edit without replaying writes", async (t) => {
  const srv = await startTempServer(t);
  const state = {}, messages = [], writes = [];
  let visible;
  const sync = createSyncController({
    state,
    onCardsChanged: () => { visible = { ...state.counts }; },
    onBulkFeedback: msg => messages.push(msg),
    onToast: msg => messages.push(msg),
    async fetchImpl(url, init) {
      const res = await fetch(srv.baseUrl + url, init);
      if (init.method !== "POST") return res;
      writes.push(url);
      await res.body.cancel();
      throw new Error("Response lost");
    },
  });
  await sync.loadInitial();
  const before = { ...state.counts };
  await Promise.all([sync.adjustCard("floor_it", 1), sync.submitBulk("1 Delamain Cab")]);
  assert.deepEqual(writes, ["/api/card", "/api/bulk-add"]);
  assert.equal(visible.floor_it, (before.floor_it || 0) + 1);
  assert.equal(visible.delamain_cab, (before.delamain_cab || 0) + 1);
  assert.equal(state.results.status, "stale");
  assert.equal(messages.filter(m => m.includes("before retrying")).length, 2);
});

test("evaluateResultsFreshness rejects inconsistent modern reports", () => {
  const base = {
    optimizerVersion: OPTIMIZER_VERSION,
    collectionHash: "a".repeat(64),
    simSettings: TINY_SIM_SETTINGS,
    cardsHash: hashJsonData(CARDS),
    opponentsHash: hashJsonData(OPPONENTS),
  };
  const fingerprint = computeOptimizationFingerprint(base);
  const ctx = { ...base, collectionLegends: {}, collectionMain: {}, cardById: CARD_BY_ID };

  assert.equal(evaluateResultsFreshness({ ...base, fingerprint, status: "ok", champion: null }, ctx).status, "stale");
  assert.equal(
    evaluateResultsFreshness(
      { ...base, fingerprint, status: "no_viable_trio", champion: { name: "Oops", legends: ["a", "b", "c"], decklistText: "1 Foo" } },
      ctx,
    ).status,
    "stale",
  );
  // Missing cardById fails closed for both ok and no_viable_trio
  assert.equal(
    evaluateResultsFreshness({ ...base, fingerprint, status: "no_viable_trio", champion: null }, { ...ctx, cardById: null }).status,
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
  await new Promise((resolve) => tracker.listen(0, "127.0.0.1", resolve));
  t.after(() => tracker.close());
  await assert.rejects(
    promisify(execFile)(process.execPath, [path.join(APP_ROOT, "sim/auto-optimize.mjs")], {
      env: {
        ...process.env,
        TRACKER_URL: `http://127.0.0.1:${tracker.address().port}`,
        SIM_MAX_ATTEMPTS: "2",
        SIM_BOT: "medium",
      },
    }),
    { code: 1, stdout: /discarded stale results/ },
  );
  assert.equal(attempts, 2);
});

test("retries transient read socket errors without losing change detection, surfaces persistent read errors, and never replays POST writes", async (t) => {
  const srv = await startTempServer(t);
  let intercept = null;
  const seenConnections = [];
  const rawListeners = srv.server.listeners("request");
  srv.server.removeAllListeners("request");
  srv.server.on("request", (req, res) => {
    seenConnections.push(`${req.method} ${req.url}:${req.headers.connection}`);
    if (intercept && intercept(req, res)) return;
    for (const fn of rawListeners) fn.call(srv.server, req, res);
  });

  // 1. Initial GET /api/results + mid-run GET /api/collection socket drops recover via retry
  let resultsGets = 0;
  let droppedInitialResults = false;
  let droppedMidRunCollection = false;
  let collectionGets = 0;
  intercept = (req) => {
    if (req.method === "GET" && req.url === "/api/results") {
      resultsGets++;
      if (!droppedInitialResults) {
        droppedInitialResults = true;
        req.socket.destroy();
        return true;
      }
    }
    if (req.method === "GET" && req.url === "/api/collection") {
      collectionGets++;
      if (collectionGets === 2 && !droppedMidRunCollection) {
        droppedMidRunCollection = true;
        req.socket.destroy();
        return true;
      }
    }
    return false;
  };
  const run1 = await optimize(srv, makeDeterministicWorker(), { force: true });
  assert.equal(run1.action, "updated");
  assert.equal(run1.attempts, 1);
  assert.equal(droppedInitialResults, true);
  assert.equal(resultsGets, 2);
  assert.equal(droppedMidRunCollection, true);
  assert.ok(seenConnections.includes("GET /api/collection:close"));
  assert.ok(seenConnections.includes("GET /api/results:close"));
  assert.ok(seenConnections.includes("POST /api/results:close"));

  // 2. Stale socket on mid-run collection check still detects a concurrent collection change
  let mutatedAndDropped = false;
  let dropNextCollection = false;
  intercept = (req) => {
    if (req.method === "GET" && req.url === "/api/collection" && dropNextCollection) {
      dropNextCollection = false;
      req.socket.destroy();
      return true;
    }
    return false;
  };
  const run2 = await optimize(
    srv,
    makeDeterministicWorker(async (req) => {
      if (!mutatedAndDropped && req.phase === "evolve" && req.attempt === 1) {
        mutatedAndDropped = true;
        await apiJson(srv.baseUrl, "/api/card", { id: "floor_it", delta: 1 });
        dropNextCollection = true;
      }
    }),
    { force: true },
  );
  const latestCol = (await apiJson(srv.baseUrl, "/api/collection")).body;
  assert.equal(run2.action, "updated");
  assert.equal(run2.attempts, 2);
  assert.equal(run2.collectionHash, latestCol.sha256);
  assert.equal(dropNextCollection, false);

  // 3. Persistent read socket failures exhaust bounded retries and surface UND_ERR_SOCKET
  let persistentGets = 0;
  intercept = (req) => {
    if (req.method === "GET" && req.url === "/api/collection") {
      persistentGets++;
      req.socket.destroy();
      return true;
    }
    return false;
  };
  await assert.rejects(
    optimize(srv, makeDeterministicWorker(), { force: true }),
    (err) => err?.cause?.code === "UND_ERR_SOCKET",
  );
  assert.equal(persistentGets, 3);

  // 4. Non-retryable HTTP errors on reads are not retried
  let httpErrorGets = 0;
  intercept = (req, res) => {
    if (req.method === "GET" && req.url === "/api/collection") {
      httpErrorGets++;
      res.writeHead(500).end("boom");
      return true;
    }
    return false;
  };
  await assert.rejects(
    optimize(srv, makeDeterministicWorker(), { force: true }),
    /Failed to fetch collection: HTTP 500/,
  );
  assert.equal(httpErrorGets, 1);

  // 5. POST /api/results socket drop is never replayed
  let postDrops = 0;
  intercept = (req) => {
    if (req.method === "POST" && req.url === "/api/results") {
      postDrops++;
      req.socket.destroy();
      return true;
    }
    return false;
  };
  await assert.rejects(
    optimize(srv, makeDeterministicWorker(), { force: true }),
    (err) => err?.cause?.code === "UND_ERR_SOCKET",
  );
  assert.equal(postDrops, 1);
  intercept = null;
});
