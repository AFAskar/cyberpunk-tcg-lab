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
    simSettings: {
      bot: settings.bot,
      population: settings.population,
      generations: settings.generations,
      gamesPerOpp: settings.gamesPerOpp,
      finalGamesPerOpp: settings.finalGamesPerOpp,
    },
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

  if (isMissingReport(stored)) {
    return {
      status: "missing",
      isCurrent: false,
      isStale: false,
      isLegacy: false,
      reason: "No optimization results stored yet.",
      currentCollectionHash: collectionHash,
      reportCollectionHash: null,
    };
  }

  const reportCollectionHash =
    typeof stored.collectionHash === "string" ? stored.collectionHash : null;

  // Legacy report (pre-fingerprint format, e.g. initial-results.json or older auto-optimize output)
  if (typeof stored.fingerprint !== "string" || !stored.fingerprint) {
    if (!isValidChampion(stored.champion)) {
      return {
        status: "stale",
        isCurrent: false,
        isStale: true,
        isLegacy: true,
        reason: "Stored legacy report is incomplete or unusable.",
        currentCollectionHash: collectionHash,
        reportCollectionHash,
      };
    }

    const isInitialSeed = reportCollectionHash === "initial-seed";
    const matchesCollection = isInitialSeed
      ? Boolean(initialCollectionHash && collectionHash === initialCollectionHash)
      : Boolean(reportCollectionHash && reportCollectionHash === collectionHash);

    if (!matchesCollection) {
      return {
        status: "stale",
        isCurrent: false,
        isStale: true,
        isLegacy: true,
        reason: isInitialSeed
          ? "Collection has changed since the bundled legacy seed report."
          : "Collection has changed since this legacy report was generated.",
        currentCollectionHash: collectionHash,
        reportCollectionHash,
      };
    }

    return {
      status: "legacy",
      isCurrent: false,
      isStale: false,
      isLegacy: true,
      reason: isInitialSeed
        ? "Legacy bundled seed report (not yet verified by the current optimizer)."
        : "Legacy optimization report without freshness fingerprint (recompute recommended).",
      currentCollectionHash: collectionHash,
      reportCollectionHash,
    };
  }

  // Modern fingerprinted report
  if (reportCollectionHash !== collectionHash) {
    return {
      status: "stale",
      isCurrent: false,
      isStale: true,
      isLegacy: false,
      reason: "Collection has changed since this optimization ran.",
      currentCollectionHash: collectionHash,
      reportCollectionHash,
    };
  }

  if (
    String(stored.optimizerVersion || "") !== String(optimizerVersion) ||
    stored.cardsHash !== cardsHash ||
    stored.opponentsHash !== opponentsHash
  ) {
    return {
      status: "stale",
      isCurrent: false,
      isStale: true,
      isLegacy: false,
      reason: "Card catalog, opponents, or optimizer version changed since this optimization ran.",
      currentCollectionHash: collectionHash,
      reportCollectionHash,
    };
  }

  if (!isValidSimSettings(stored.simSettings)) {
    return {
      status: "stale",
      isCurrent: false,
      isStale: true,
      isLegacy: false,
      reason: "Stored simulation settings are missing or invalid.",
      currentCollectionHash: collectionHash,
      reportCollectionHash,
    };
  }

  const expectedFingerprint = computeOptimizationFingerprint({
    optimizerVersion,
    collectionHash,
    simSettings: stored.simSettings,
    cardsHash,
    opponentsHash,
  });

  if (stored.fingerprint !== expectedFingerprint) {
    return {
      status: "stale",
      isCurrent: false,
      isStale: true,
      isLegacy: false,
      reason: "Stored optimization fingerprint does not match current inputs.",
      currentCollectionHash: collectionHash,
      reportCollectionHash,
    };
  }

  if (stored.status === "no_viable_trio") {
    if (stored.champion != null) {
      return {
        status: "stale",
        isCurrent: false,
        isStale: true,
        isLegacy: false,
        reason: "Stored no-viable-trio report unexpectedly contains a champion.",
        currentCollectionHash: collectionHash,
        reportCollectionHash,
      };
    }
    return {
      status: "no_viable_trio",
      isCurrent: true,
      isStale: false,
      isLegacy: false,
      reason: "Current collection has no viable Legend trio with at least 40 matching main-deck cards.",
      currentCollectionHash: collectionHash,
      reportCollectionHash,
    };
  }

  if (stored.status === "ok" && isValidChampion(stored.champion)) {
    return {
      status: "current",
      isCurrent: true,
      isStale: false,
      isLegacy: false,
      reason: "Up to date with current collection.",
      currentCollectionHash: collectionHash,
      reportCollectionHash,
    };
  }

  return {
    status: "stale",
    isCurrent: false,
    isStale: true,
    isLegacy: false,
    reason: "Stored optimization report is incomplete or unusable.",
    currentCollectionHash: collectionHash,
    reportCollectionHash,
  };
}

export function isStoredResultUsableForRun(stored, runContext) {
  const {
    collectionHash,
    simSettings,
    optimizerVersion = OPTIMIZER_VERSION,
    cardsHash,
    opponentsHash,
    hasViableTrios,
  } = runContext;

  const freshness = evaluateResultsFreshness(stored, {
    collectionHash,
    optimizerVersion,
    cardsHash,
    opponentsHash,
  });

  if (!freshness.isCurrent) return false;

  const targetFingerprint = computeOptimizationFingerprint({
    optimizerVersion,
    collectionHash,
    simSettings,
    cardsHash,
    opponentsHash,
  });

  if (stored.fingerprint !== targetFingerprint) return false;

  if (typeof hasViableTrios === "boolean") {
    if (hasViableTrios && freshness.status !== "current") return false;
    if (!hasViableTrios && freshness.status !== "no_viable_trio") return false;
  }

  return true;
}
