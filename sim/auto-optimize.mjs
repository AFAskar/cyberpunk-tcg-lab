import { execFileSync } from "node:child_process";
import { existsSync, mkdirSync, readFileSync, writeFileSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const APP_ROOT = path.resolve(__dirname, "..");

const TRACKER_URL = (process.env.TRACKER_URL || "http://127.0.0.1:3000").replace(/\/+$/, "");
const DATA_DIR = process.env.DATA_DIR || "/data";
const HASH_FILE = path.join(DATA_DIR, "last-sim-hash.txt");
const FORCE = process.argv.includes("--force") || process.env.FORCE === "1";

const SIM_BOT = process.env.SIM_BOT || "medium";
const SIM_THREADS = Number(process.env.SIM_THREADS || Math.max(1, Math.min(4, os.cpus().length)));
const SIM_POPULATION = Number(process.env.SIM_POPULATION || 12);
const SIM_GENERATIONS = Number(process.env.SIM_GENERATIONS || 4);
const SIM_GAMES_PER_OPP = Number(process.env.SIM_GAMES_PER_OPP || 4);
const SIM_FINAL_GAMES_PER_OPP = Number(process.env.SIM_FINAL_GAMES_PER_OPP || 12);

const CARDS = JSON.parse(readFileSync(path.join(APP_ROOT, "data/cards.json"), "utf8"));
const CARD_BY_ID = new Map(CARDS.map((c) => [c.id, c]));
const OPPONENTS = JSON.parse(readFileSync(path.join(__dirname, "opponents-11.json"), "utf8"));
const WORKER_PATH = path.join(__dirname, "fleet-worker.mjs");

function mulberry32(seed) {
  let a = seed >>> 0;
  return () => {
    a |= 0;
    a = (a + 0x6d2b79f5) | 0;
    let t = Math.imul(a ^ (a >>> 15), 1 | a);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

function getViableTrios(collectionLegends, collectionMain) {
  const legendIds = Object.keys(collectionLegends).filter((id) => collectionLegends[id] > 0 && CARD_BY_ID.has(id)).sort();
  const trios = [];
  for (let i = 0; i < legendIds.length; i++) {
    for (let j = i + 1; j < legendIds.length; j++) {
      for (let k = j + 1; k < legendIds.length; k++) {
        const legends = [legendIds[i], legendIds[j], legendIds[k]];
        const colors = new Set(legends.map((id) => CARD_BY_ID.get(id).color));
        const pool = {};
        let total = 0;
        for (const [cardId, qty] of Object.entries(collectionMain)) {
          const card = CARD_BY_ID.get(cardId);
          if (!card || qty <= 0) continue;
          if (colors.has(card.color)) {
            const capped = Math.min(3, qty);
            pool[cardId] = capped;
            total += capped;
          }
        }
        if (total >= 40) {
          const trioName = legends.map((id) => CARD_BY_ID.get(id).name.split(" ")[0]).join("+");
          trios.push({ id: trioName, legends, pool, total });
        }
      }
    }
  }
  return trios;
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

function runWorker(decks, gamesPerOpp, baseSeed, bot = SIM_BOT) {
  const payload = {
    bot,
    baseSeed,
    gamesPerOpp,
    threads: SIM_THREADS,
    opponents: OPPONENTS,
    decks,
  };
  const stdout = execFileSync(process.execPath, [WORKER_PATH, "-"], {
    input: JSON.stringify(payload),
    encoding: "utf8",
    maxBuffer: 32 * 1024 * 1024,
  });
  return JSON.parse(stdout);
}

function formatDecklist(title, legends, main) {
  const counts = {};
  for (const id of main) counts[id] = (counts[id] || 0) + 1;
  const groups = { Unit: [], Gear: [], Program: [] };
  for (const [id, qty] of Object.entries(counts)) {
    const card = CARD_BY_ID.get(id);
    if (card && groups[card.type]) {
      groups[card.type].push({ qty, name: card.displayName, cost: card.cost ?? 99 });
    }
  }
  for (const list of Object.values(groups)) {
    list.sort((a, b) => a.cost - b.cost || a.name.localeCompare(b.name));
  }
  const lines = [`# ${title}`, "", `// Legends (${legends.length})`];
  for (const id of legends) lines.push(`1 ${CARD_BY_ID.get(id)?.displayName || id}`);
  for (const [type, list] of Object.entries(groups)) {
    const sum = list.reduce((a, b) => a + b.qty, 0);
    lines.push("", `// ${type}s (${sum})`);
    for (const item of list) lines.push(`${item.qty} ${item.name}`);
  }
  return lines.join("\n");
}

async function main() {
  console.log(`[auto-optimize] Fetching collection from ${TRACKER_URL}/api/collection`);
  const colRes = await fetch(`${TRACKER_URL}/api/collection`);
  if (!colRes.ok) throw new Error(`Failed to fetch collection: HTTP ${colRes.status}`);
  const collection = await colRes.json();

  let lastHash = "";
  if (existsSync(HASH_FILE)) {
    lastHash = readFileSync(HASH_FILE, "utf8").trim();
  }

  if (!FORCE && lastHash === collection.sha256) {
    console.log(`[auto-optimize] Collection unchanged (sha256=${collection.sha256.slice(0, 12)}). Skipping.`);
    return;
  }

  console.log(`[auto-optimize] Collection changed (old=${lastHash.slice(0, 12) || "none"}, new=${collection.sha256.slice(0, 12)}). Starting optimization...`);
  const trios = getViableTrios(collection.collectionLegends || {}, collection.collectionMain || {});
  if (!trios.length) {
    console.log("[auto-optimize] No viable Legend trios with >= 40 matching main-deck cards.");
    return;
  }

  const rng = mulberry32(parseInt(collection.sha256.slice(0, 8), 16) || 1337);
  const candidates = [];

  for (const trio of trios) {
    console.log(`[auto-optimize] Evolving trio ${trio.id} (pool=${trio.total} cards)...`);
    let pop = Array.from({ length: SIM_POPULATION }, (_, idx) => ({
      name: `${trio.id}#init-${idx}`,
      trio: trio.id,
      legends: trio.legends,
      main: randomDeck(trio.pool, rng, 40),
    }));

    for (let gen = 0; gen < SIM_GENERATIONS; gen++) {
      const res = runWorker(
        pop.map((d) => ({ name: d.name, legends: d.legends, main: d.main })),
        SIM_GAMES_PER_OPP,
        10000 + gen * 1000,
      );
      const scored = pop.map((d, idx) => ({ ...d, winRate: res.results[idx].winRate, wins: res.results[idx].wins, games: res.results[idx].games }));
      scored.sort((a, b) => b.winRate - a.winRate);
      const elites = scored.slice(0, Math.max(2, Math.floor(SIM_POPULATION / 3)));
      console.log(`  gen ${gen + 1}/${SIM_GENERATIONS}: best ${(elites[0].winRate * 100).toFixed(2)}%`);
      if (gen === SIM_GENERATIONS - 1) {
        candidates.push(...elites.slice(0, 2));
      } else {
        const nextPop = [...elites];
        while (nextPop.length < SIM_POPULATION) {
          const parent = elites[Math.floor(rng() * elites.length)];
          nextPop.push({
            name: `${trio.id}#g${gen + 1}-${nextPop.length}`,
            trio: trio.id,
            legends: trio.legends,
            main: mutateDeck(parent.main, trio.pool, rng),
          });
        }
        pop = nextPop;
      }
    }
  }

  console.log(`[auto-optimize] Running final evaluation on ${candidates.length} finalists (${SIM_FINAL_GAMES_PER_OPP} games/opp × ${OPPONENTS.length} opps)...`);
  const finalRes = runWorker(
    candidates.map((d, i) => ({ name: `${d.trio}#${i + 1}`, legends: d.legends, main: d.main })),
    SIM_FINAL_GAMES_PER_OPP,
    90000,
  );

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
    generatedAt: new Date().toISOString(),
    collectionHash: collection.sha256,
    summary: `Auto-optimized champion (${champ.trio}, ${champ.main.length} cards): ${(champ.mediumWinRate * 100).toFixed(2)}% ${SIM_BOT} WR (${champ.wins}W-${champ.losses}L across ${champ.games} games vs ${OPPONENTS.length} opponents).`,
    champion: {
      name: title,
      trio: champ.trio,
      size: champ.main.length,
      mediumWinRate: champ.mediumWinRate,
      legends: champ.legends,
      decklistText: formatDecklist(title, champ.legends, champ.main),
    },
    topDecks: ranked.slice(0, 5).map((d, idx) => ({
      rank: idx + 1,
      name: d.name,
      trio: d.trio,
      size: d.main.length,
      mediumWinRate: d.mediumWinRate,
    })),
  };

  const postRes = await fetch(`${TRACKER_URL}/api/results`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(report),
  });
  if (!postRes.ok) throw new Error(`Failed to post results: HTTP ${postRes.status}`);

  mkdirSync(DATA_DIR, { recursive: true });
  writeFileSync(HASH_FILE, `${collection.sha256}\n`, "utf8");
  console.log(`[auto-optimize] Done! Posted champion ${title} (${(champ.mediumWinRate * 100).toFixed(2)}% WR).`);
}

main().catch((err) => {
  console.error("[auto-optimize] Error:", err);
  process.exit(1);
});
