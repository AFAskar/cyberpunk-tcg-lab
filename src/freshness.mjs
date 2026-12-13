import { createHash } from "node:crypto";

export const OPTIMIZER_VERSION = "2";

const DEFAULT_SIM_SETTINGS = Object.freeze({
  bot: "medium",
  population: 12,
  generations: 4,
  gamesPerOpp: 4,
  finalGamesPerOpp: 12,
});
const SIM_INT_KEYS = ["population", "generations", "gamesPerOpp", "finalGamesPerOpp"];
// Named profiles and aliases accepted by fleet-worker.mjs.
const SUPPORTED_BOTS = new Set(["easy", "medium", "hard", "hard-main", "mixed", "fast", "lookahead", "deep", "hard-v1"]);

export function normalizePositiveInt(value, fallback) {
  const n = Number(value);
  return Number.isFinite(n) && n >= 1 ? Math.floor(n) : fallback;
}

export function normalizeSimSettings(raw = {}) {
  const bot = typeof raw?.bot === "string" && raw.bot.trim() ? raw.bot.trim() : DEFAULT_SIM_SETTINGS.bot;
  const out = { bot };
  for (const key of SIM_INT_KEYS) out[key] = normalizePositiveInt(raw?.[key], DEFAULT_SIM_SETTINGS[key]);
  return out;
}

export function isValidSimSettings(raw) {
  return Boolean(
    raw && typeof raw === "object" && !Array.isArray(raw) &&
    SUPPORTED_BOTS.has(raw.bot) &&
    SIM_INT_KEYS.every((k) => Number.isInteger(raw[k]) && raw[k] >= 1),
  );
}

function sameSimSettings(a, b) {
  return a.bot === b.bot && SIM_INT_KEYS.every((k) => a[k] === b[k]);
}

function canonicalJson(value) {
  if (value === null || typeof value !== "object") return JSON.stringify(value);
  if (Array.isArray(value)) return `[${value.map(canonicalJson).join(",")}]`;
  const entries = [];
  for (const key of Object.keys(value).sort()) {
    if (value[key] !== undefined) entries.push(`${JSON.stringify(key)}:${canonicalJson(value[key])}`);
  }
  return `{${entries.join(",")}}`;
}

export function hashJsonData(data) {
  return createHash("sha256").update(canonicalJson(data)).digest("hex");
}

export function computeOptimizationFingerprint({
  optimizerVersion = OPTIMIZER_VERSION,
  collectionHash,
  simSettings,
  cardsHash,
  opponentsHash,
}) {
  return hashJsonData({
    optimizerVersion: String(optimizerVersion),
    collectionHash: String(collectionHash || ""),
    simSettings: normalizeSimSettings(simSettings),
    cardsHash: String(cardsHash || ""),
    opponentsHash: String(opponentsHash || ""),
  });
}

export function buildTrioPool(legends, collectionMain, cardById) {
  const colors = new Set();
  for (const id of legends) {
    const card = cardById?.get(id);
    if (!card) return null;
    colors.add(card.color);
  }
  const pool = {};
  let total = 0;
  for (const [cardId, qty] of Object.entries(collectionMain || {})) {
    const card = cardById.get(cardId);
    if (!card || card.type === "Legend" || qty <= 0 || !colors.has(card.color)) continue;
    const capped = Math.min(3, Math.floor(qty));
    if (capped <= 0) continue;
    pool[cardId] = capped;
    total += capped;
  }
  return { pool, total };
}

export function hasViableTrio(collectionLegends, collectionMain, cardById) {
  if (!cardById) return false;
  const legendColors = new Set();
  let ownedLegends = 0;
  for (const [id, qty] of Object.entries(collectionLegends || {})) {
    const card = cardById.get(id);
    if (qty > 0 && card?.type === "Legend") {
      ownedLegends++;
      legendColors.add(card.color);
    }
  }
  if (ownedLegends < 3) return false;

  const totalsByColor = new Map();
  for (const [id, qty] of Object.entries(collectionMain || {})) {
    const card = cardById.get(id);
    if (!card || card.type === "Legend" || qty <= 0 || !legendColors.has(card.color)) continue;
    const capped = Math.min(3, Math.floor(qty));
    if (capped <= 0) continue;
    const next = (totalsByColor.get(card.color) || 0) + capped;
    if (next >= 40) return true;
    totalsByColor.set(card.color, next);
  }
  const top3 = [...totalsByColor.values()].sort((a, b) => b - a).slice(0, 3);
  return top3.reduce((sum, n) => sum + n, 0) >= 40;
}

export function getViableTrios(collectionLegends, collectionMain, cardById) {
  const legendIds = Object.keys(collectionLegends || {})
    .filter((id) => collectionLegends[id] > 0 && cardById.get(id)?.type === "Legend")
    .sort();
  const trios = [];
  for (let i = 0; i < legendIds.length; i++) {
    for (let j = i + 1; j < legendIds.length; j++) {
      for (let k = j + 1; k < legendIds.length; k++) {
        const legends = [legendIds[i], legendIds[j], legendIds[k]];
        const built = buildTrioPool(legends, collectionMain, cardById);
        if (built && built.total >= 40) {
          const id = legends.map((lid) => cardById.get(lid).name.split(" ")[0]).join("+");
          trios.push({ id, legends, pool: built.pool, total: built.total });
        }
      }
    }
  }
  return trios;
}

export function formatDecklist(title, legends, main, cardById) {
  const counts = {};
  for (const id of main) counts[id] = (counts[id] || 0) + 1;
  const groups = { Unit: [], Gear: [], Program: [] };
  for (const [id, qty] of Object.entries(counts)) {
    const card = cardById.get(id);
    if (card && groups[card.type]) {
      groups[card.type].push({ qty, name: card.displayName, cost: card.cost ?? 99 });
    }
  }
  for (const list of Object.values(groups)) {
    list.sort((a, b) => a.cost - b.cost || (a.name < b.name ? -1 : a.name > b.name ? 1 : 0));
  }
  const lines = [`# ${title}`, "", `// Legends (${legends.length})`];
  for (const id of legends) lines.push(`1 ${cardById.get(id)?.displayName || id}`);
  for (const [type, list] of Object.entries(groups)) {
    const sum = list.reduce((a, b) => a + b.qty, 0);
    lines.push("", `// ${type}s (${sum})`);
    for (const item of list) lines.push(`${item.qty} ${item.name}`);
  }
  return lines.join("\n");
}

function hasBasicChampionShape(champion) {
  return Boolean(
    champion && typeof champion === "object" && !Array.isArray(champion) &&
    typeof champion.decklistText === "string" && champion.decklistText.trim().length > 0 &&
    Array.isArray(champion.legends) && champion.legends.length === 3,
  );
}

function isValidChampionForCollection(champion, { collectionLegends, collectionMain, cardById }) {
  if (
    !hasBasicChampionShape(champion) || !cardById ||
    typeof champion.name !== "string" || !champion.name.trim() || /[\r\n\u2028\u2029]/.test(champion.name) ||
    !Array.isArray(champion.main) || champion.main.length !== 40
  ) {
    return false;
  }
  const { legends, main, name, decklistText } = champion;
  if (
    new Set(legends).size !== 3 ||
    !legends.every((id) => (collectionLegends?.[id] || 0) > 0 && cardById.get(id)?.type === "Legend")
  ) {
    return false;
  }
  const built = buildTrioPool(legends, collectionMain, cardById);
  if (!built || built.total < 40) return false;
  const remaining = new Map(Object.entries(built.pool));
  for (const id of main) {
    const left = remaining.get(id) || 0;
    if (left <= 0) return false;
    remaining.set(id, left - 1);
  }
  return decklistText === formatDecklist(name, legends, main, cardById);
}

export function evaluateResultsFreshness(stored, context) {
  const {
    collectionHash, collectionLegends, collectionMain, cardById,
    initialCollectionHash = null, optimizerVersion = OPTIMIZER_VERSION,
    simSettings, cardsHash, opponentsHash,
  } = context;
  const reportCollectionHash = stored?.collectionHash ?? null;
  const isLegacy = !stored?.fingerprint;
  const result = (status, reason) => ({
    status, reason, currentCollectionHash: collectionHash, reportCollectionHash,
    isCurrent: status === "current" || status === "no_viable_trio",
    isStale: status === "stale",
    isLegacy: isLegacy && status !== "missing",
  });

  if (
    !stored || typeof stored !== "object" || Array.isArray(stored) || stored.empty === true ||
    !(stored.fingerprint || stored.status || stored.champion || stored.collectionHash)
  ) {
    return result("missing", "No optimization results stored yet.");
  }

  const effectiveHash = isLegacy && reportCollectionHash === "initial-seed"
    ? initialCollectionHash
    : reportCollectionHash;
  if (effectiveHash !== collectionHash) {
    return result("stale", "Collection has changed since this optimization ran.");
  }
  if (isLegacy) {
    return hasBasicChampionShape(stored.champion)
      ? result("legacy", "Legacy result awaiting verification by the current optimizer.")
      : result("stale", "Stored legacy report is incomplete.");
  }

  const requiredSettings = simSettings ? normalizeSimSettings(simSettings) : null;
  if (
    stored.optimizerVersion !== optimizerVersion ||
    stored.cardsHash !== cardsHash ||
    stored.opponentsHash !== opponentsHash ||
    !isValidSimSettings(stored.simSettings) ||
    (requiredSettings && !sameSimSettings(stored.simSettings, requiredSettings)) ||
    stored.fingerprint !== computeOptimizationFingerprint({
      optimizerVersion, collectionHash, simSettings: stored.simSettings, cardsHash, opponentsHash,
    })
  ) {
    return result("stale", "Stored result no longer matches the optimizer inputs.");
  }

  if (
    stored.status === "no_viable_trio" && stored.champion == null &&
    cardById && !hasViableTrio(collectionLegends, collectionMain, cardById)
  ) {
    return result("no_viable_trio", "No viable Legend trio with at least 40 matching main-deck cards.");
  }
  if (
    stored.status === "ok" &&
    isValidChampionForCollection(stored.champion, { collectionLegends, collectionMain, cardById })
  ) {
    return result("current", "Up to date with current collection.");
  }
  return result("stale", "Stored optimization report is incomplete.");
}
