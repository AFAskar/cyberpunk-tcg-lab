import { createHash } from "node:crypto";
import {
  existsSync,
  mkdirSync,
  readFileSync,
  renameSync,
  unlinkSync,
  writeFileSync,
} from "node:fs";
import path from "node:path";
import { hashJsonData } from "../src/freshness.mjs";

export const EVAL_CACHE_VERSION = 1;
export const DEFAULT_MAX_CACHE_ENTRIES = 25000;

let tmpWriteSeq = 0;

export function computeFileSha256(filePath) {
  return createHash("sha256").update(readFileSync(path.resolve(filePath))).digest("hex");
}

export function buildDeckEvalCacheKey({
  simEngineHash,
  cardsHash,
  opponentsHash,
  bot,
  gamesPerOpp,
  baseSeed,
  deck,
}) {
  return hashJsonData({
    v: EVAL_CACHE_VERSION,
    simEngineHash: String(simEngineHash || ""),
    cardsHash: String(cardsHash || ""),
    opponentsHash: String(opponentsHash || ""),
    bot: String(bot || ""),
    gamesPerOpp: Number(gamesPerOpp),
    baseSeed: Number(baseSeed),
    legends: Array.isArray(deck?.legends) ? deck.legends : [],
    main: Array.isArray(deck?.main) ? deck.main : [],
    sideboard: Array.isArray(deck?.sideboard) ? deck.sideboard : [],
  });
}

function isValidCounts(wins, losses, draws, games, expectedGames) {
  return (
    Number.isInteger(wins) &&
    wins >= 0 &&
    Number.isInteger(losses) &&
    losses >= 0 &&
    Number.isInteger(draws) &&
    draws >= 0 &&
    Number.isInteger(games) &&
    games >= 0 &&
    wins + losses + draws === games &&
    (expectedGames == null || games === expectedGames)
  );
}

function toResultRecord(wins, losses, draws, games) {
  return {
    wins,
    losses,
    draws,
    games,
    winRate: games > 0 ? Number((wins / games).toFixed(4)) : 0,
  };
}

function trimToLimit(map, limit) {
  while (map.size > limit) {
    const oldestKey = map.keys().next().value;
    map.delete(oldestKey);
  }
}

function atomicWriteJson(filePath, obj) {
  mkdirSync(path.dirname(filePath), { recursive: true });
  const tmpPath = `${filePath}.${process.pid}.${Date.now()}.${++tmpWriteSeq}.tmp`;
  try {
    writeFileSync(tmpPath, JSON.stringify(obj) + "\n", "utf8");
    renameSync(tmpPath, filePath);
  } catch (err) {
    try {
      unlinkSync(tmpPath);
    } catch {
      // Best-effort cleanup of partial temp file.
    }
    throw err;
  }
}

/**
 * Bounded, disposable, single-writer LRU cache for exact deck evaluation inputs.
 * In distributed mode, only the coordinator reads and writes the cache file;
 * pull workers never access it. Corrupt or missing files are safely ignored.
 * LRU recency is refreshed in memory on hits and persisted when new entries are
 * saved (approximate across read-only invocations to avoid disk writes on warm runs).
 */
export function createDeckEvalCache({
  cachePath = null,
  maxEntries = DEFAULT_MAX_CACHE_ENTRIES,
  logger = console,
} = {}) {
  const entries = new Map();
  let dirty = false;

  const limit = Number.isInteger(maxEntries) && maxEntries >= 1
    ? maxEntries
    : DEFAULT_MAX_CACHE_ENTRIES;

  if (cachePath && existsSync(cachePath)) {
    try {
      const parsed = JSON.parse(readFileSync(cachePath, "utf8"));
      if (
        parsed &&
        typeof parsed === "object" &&
        parsed.version === EVAL_CACHE_VERSION &&
        parsed.entries &&
        typeof parsed.entries === "object" &&
        !Array.isArray(parsed.entries)
      ) {
        for (const [key, raw] of Object.entries(parsed.entries)) {
          if (!Array.isArray(raw) || raw.length !== 4) continue;
          const [wins, losses, draws, games] = raw;
          if (!isValidCounts(wins, losses, draws, games, null)) continue;
          entries.set(key, [wins, losses, draws, games]);
        }
        trimToLimit(entries, limit);
      }
    } catch (err) {
      logger.log?.(
        `[auto-optimize] Ignoring unreadable deck cache at ${cachePath}: ${err?.message || err}`,
      );
    }
  }

  function get(key, expectedGames = null) {
    const raw = entries.get(key);
    if (!raw) return null;
    const [wins, losses, draws, games] = raw;
    if (!isValidCounts(wins, losses, draws, games, expectedGames)) {
      entries.delete(key);
      dirty = true;
      return null;
    }
    entries.delete(key);
    entries.set(key, raw);
    return toResultRecord(wins, losses, draws, games);
  }

  function set(key, result, expectedGames = null) {
    if (!result || typeof result !== "object") return false;
    const { wins, losses, draws, games } = result;
    if (!isValidCounts(wins, losses, draws, games, expectedGames)) return false;
    entries.delete(key);
    entries.set(key, [wins, losses, draws, games]);
    trimToLimit(entries, limit);
    dirty = true;
    return true;
  }

  function save() {
    if (!cachePath || !dirty) return false;
    try {
      const serialized = {};
      for (const [key, val] of entries.entries()) {
        serialized[key] = val;
      }
      atomicWriteJson(cachePath, {
        version: EVAL_CACHE_VERSION,
        updatedAt: new Date().toISOString(),
        entries: serialized,
      });
      dirty = false;
      return true;
    } catch (err) {
      logger.log?.(
        `[auto-optimize] Could not persist deck cache to ${cachePath}: ${err?.message || err}`,
      );
      return false;
    }
  }

  return {
    get,
    set,
    save,
    size: () => entries.size,
    isDirty: () => dirty,
    cachePath,
  };
}
