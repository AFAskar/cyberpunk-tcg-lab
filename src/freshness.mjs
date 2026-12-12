import { createHash } from "node:crypto";

export const OPTIMIZER_VERSION = "2";

export const DEFAULT_SIM_SETTINGS = Object.freeze({
  bot: "medium",
  population: 12,
  generations: 4,
  gamesPerOpp: 4,
  finalGamesPerOpp: 12,
});

export function normalizePositiveInt(value, fallback) {
  const n = Number(value);
  if (!Number.isFinite(n) || n < 1) return fallback;
  return Math.floor(n);
}

export function normalizeSimSettings(raw = {}) {
  const bot =
    typeof raw?.bot === "string" && raw.bot.trim()
      ? raw.bot.trim()
      : DEFAULT_SIM_SETTINGS.bot;
  return {
    bot,
    population: normalizePositiveInt(raw?.population, DEFAULT_SIM_SETTINGS.population),
    generations: normalizePositiveInt(raw?.generations, DEFAULT_SIM_SETTINGS.generations),
    gamesPerOpp: normalizePositiveInt(raw?.gamesPerOpp, DEFAULT_SIM_SETTINGS.gamesPerOpp),
    finalGamesPerOpp: normalizePositiveInt(
      raw?.finalGamesPerOpp,
      DEFAULT_SIM_SETTINGS.finalGamesPerOpp,
    ),
  };
}

// Named profiles and aliases accepted by fleet-worker.mjs.
const supportedBots = new Set(["easy", "medium", "hard", "hard-main", "mixed", "fast", "lookahead", "deep", "hard-v1"]);

export function isValidSimSettings(raw) {
  if (!raw || typeof raw !== "object" || Array.isArray(raw)) return false;
  if (!supportedBots.has(raw.bot)) return false;
  for (const key of ["population", "generations", "gamesPerOpp", "finalGamesPerOpp"]) {
    const v = raw[key];
    if (typeof v !== "number" || !Number.isInteger(v) || v < 1) return false;
  }
  return true;
}

export function canonicalJson(value) {
  if (value === null || typeof value !== "object") {
    return JSON.stringify(value);
  }
  if (Array.isArray(value)) {
    return `[${value.map((item) => canonicalJson(item)).join(",")}]`;
  }
  const keys = Object.keys(value).sort();
  const entries = [];
  for (const key of keys) {
    if (value[key] === undefined) continue;
    entries.push(`${JSON.stringify(key)}:${canonicalJson(value[key])}`);
  }
  return `{${entries.join(",")}}`;
}

export function sha256Hex(text) {
  return createHash("sha256").update(String(text)).digest("hex");
}

export function hashJsonData(data) {
  return sha256Hex(canonicalJson(data));
}

export function computeOptimizationFingerprint({
  optimizerVersion = OPTIMIZER_VERSION,
  collectionHash,
  simSettings,
  cardsHash,
  opponentsHash,
}) {
  const settings = normalizeSimSettings(simSettings);
  return hashJsonData({
    optimizerVersion: String(optimizerVersion),
    collectionHash: String(collectionHash || ""),
    simSettings: settings,
    cardsHash: String(cardsHash || ""),
    opponentsHash: String(opponentsHash || ""),
  });
}

export function getViableTrios(collectionLegends, collectionMain, cardById) {
  const legendIds = Object.keys(collectionLegends || {})
    .filter((id) => collectionLegends[id] > 0 && cardById.has(id))
    .sort();
  const trios = [];
  for (let i = 0; i < legendIds.length; i++) {
    for (let j = i + 1; j < legendIds.length; j++) {
      for (let k = j + 1; k < legendIds.length; k++) {
        const legends = [legendIds[i], legendIds[j], legendIds[k]];
        const colors = new Set(legends.map((id) => cardById.get(id).color));
        const pool = {};
        let total = 0;
        for (const [cardId, qty] of Object.entries(collectionMain || {})) {
          const card = cardById.get(cardId);
          if (!card || qty <= 0) continue;
          if (colors.has(card.color)) {
            const capped = Math.min(3, qty);
            pool[cardId] = capped;
            total += capped;
          }
        }
        if (total >= 40) {
          const trioName = legends.map((id) => cardById.get(id).name.split(" ")[0]).join("+");
          trios.push({ id: trioName, legends, pool, total });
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
    list.sort((a, b) => a.cost - b.cost || a.name.localeCompare(b.name));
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

function matchesDeck(champion, {trios, cardById}) {
  if (!isValidChampion(champion) || !Array.isArray(champion.main) || champion.main.length !== 40) return false;
  const {legends, main, name, decklistText} = champion;
  const trio = trios?.find(t => t.legends.every((id, i) => id === legends[i]));
  if (!trio) return false;
  const remaining = new Map(Object.entries(trio.pool));
  for (const id of main) {
    if (!remaining.get(id)) return false;
    remaining.set(id, remaining.get(id) - 1);
  }
  return decklistText === formatDecklist(name, legends, main, cardById);
}

export function isValidChampion(champion) {
  return Boolean(
    champion &&
      typeof champion === "object" &&
      !Array.isArray(champion) &&
      typeof champion.decklistText === "string" &&
      champion.decklistText.trim().length > 0 &&
      Array.isArray(champion.legends) &&
      champion.legends.length === 3,
  );
}

export function isMissingReport(report) {
  if (!report || typeof report !== "object" || Array.isArray(report)) return true;
  if (report.empty === true) return true;
  const hasContent =
    Boolean(report.fingerprint) ||
    Boolean(report.status) ||
    Boolean(report.champion) ||
    Boolean(report.collectionHash);
  return !hasContent;
}

export function evaluateResultsFreshness(stored, context) {
  const {
    collectionHash,
    initialCollectionHash = null,
    optimizerVersion = OPTIMIZER_VERSION,
    cardsHash,
    opponentsHash,
  } = context;

  const reportCollectionHash = stored?.collectionHash ?? null;
  const isLegacy = !stored?.fingerprint;
  function result(status, reason) {
    return {
      status, reason, currentCollectionHash: collectionHash, reportCollectionHash,
      isCurrent: status === "current" || status === "no_viable_trio",
      isStale: status === "stale",
      isLegacy: isLegacy && status !== "missing",
    };
  }

  if (isMissingReport(stored)) return result("missing", "No optimization results stored yet.");
  const seed = isLegacy && reportCollectionHash === "initial-seed";
  if ((seed ? initialCollectionHash : reportCollectionHash) !== collectionHash) {
    return result("stale", "Collection has changed since this optimization ran.");
  }
  if (isLegacy) {
    return isValidChampion(stored.champion)
      ? result("legacy", "Legacy result awaiting verification by the current optimizer.")
      : result("stale", "Stored legacy report is incomplete.");
  }
  if (stored.optimizerVersion !== optimizerVersion || stored.cardsHash !== cardsHash ||
      stored.opponentsHash !== opponentsHash || !isValidSimSettings(stored.simSettings) ||
      stored.fingerprint !== computeOptimizationFingerprint({...context, simSettings: stored.simSettings})) {
    return result("stale", "Stored result no longer matches the optimizer inputs.");
  }
  if (stored.status === "no_viable_trio" && stored.champion == null && context.trios?.length === 0) {
    return result("no_viable_trio", "No viable Legend trio with at least 40 matching main-deck cards.");
  }
  if (stored.status === "ok" && matchesDeck(stored.champion, context)) {
    return result("current", "Up to date with current collection.");
  }
  return result("stale", "Stored optimization report is incomplete.");
}

export function isStoredResultUsableForRun(stored, context) {
  const freshness = evaluateResultsFreshness(stored, context);
  return freshness.isCurrent && stored.fingerprint === computeOptimizationFingerprint(context);
}
