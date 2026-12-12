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

export function isValidSimSettings(raw) {
  if (!raw || typeof raw !== "object" || Array.isArray(raw)) return false;
  if (typeof raw.bot !== "string" || !raw.bot.trim()) return false;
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
  if (stored.status === "no_viable_trio" && stored.champion == null) {
    return result("no_viable_trio", "No viable Legend trio with at least 40 matching main-deck cards.");
  }
  if (stored.status === "ok" && isValidChampion(stored.champion)) {
    return result("current", "Up to date with current collection.");
  }
  return result("stale", "Stored optimization report is incomplete.");
}

export function isStoredResultUsableForRun(stored, context) {
  const freshness = evaluateResultsFreshness(stored, context);
  if (!freshness.isCurrent || stored.fingerprint !== computeOptimizationFingerprint(context)) return false;
  return context.hasViableTrios === undefined ||
    context.hasViableTrios === (freshness.status === "current");
}
