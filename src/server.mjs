import http from "node:http";
import { createHash } from "node:crypto";
import {
  existsSync,
  mkdirSync,
  readFileSync,
  renameSync,
  writeFileSync,
} from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import {
  OPTIMIZER_VERSION,
  evaluateResultsFreshness,
  hashJsonData,
} from "./freshness.mjs";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const APP_ROOT = path.resolve(__dirname, "..");
const DEFAULT_BUNDLED_DATA_DIR = path.join(APP_ROOT, "data");
const DEFAULT_PUBLIC_DIR = path.join(APP_ROOT, "public");
const DEFAULT_OPPONENTS_PATH = path.join(APP_ROOT, "sim", "opponents-11.json");

const PORT = Number(process.env.PORT || 3000);
const HOST = process.env.HOST || "0.0.0.0";

// Live card art loader (netdeck.gg signed URLs expire after ~5m)
const ART_API_BASE = "https://api.netdeck.gg/api/cards/cyberpunk";
const ART_PAGE_LIMIT = 60;
const ART_STALE_MS = 4 * 60 * 1000;
const ART_FORCE_COOLDOWN_MS = 30 * 1000;

let tmpWriteSeq = 0;

function ensureDataDir(dir, fallbackDir) {
  try {
    mkdirSync(dir, { recursive: true });
    return dir;
  } catch {
    mkdirSync(fallbackDir, { recursive: true });
    return fallbackDir;
  }
}

function normalizeKey(str) {
  return String(str || "")
    .toLowerCase()
    .replace(/['’`]/g, "")
    .replace(/[^a-z0-9]+/g, " ")
    .trim();
}

function atomicWriteJson(filePath, obj) {
  const tmpPath = `${filePath}.${process.pid}.${Date.now()}.${++tmpWriteSeq}.tmp`;
  writeFileSync(tmpPath, JSON.stringify(obj, null, 2) + "\n", "utf8");
  renameSync(tmpPath, filePath);
}

export function computeCollectionHash(counts) {
  const sorted = Object.keys(counts)
    .sort()
    .map((id) => `${id}:${counts[id]}`)
    .join("\n");
  return createHash("sha256").update(sorted).digest("hex");
}

function readJsonBody(req, maxBytes = 1024 * 1024) {
  return new Promise((resolve, reject) => {
    let total = 0;
    const chunks = [];
    req.on("data", (chunk) => {
      total += chunk.length;
      if (total > maxBytes) {
        reject(new Error("Payload too large"));
        req.destroy();
        return;
      }
      chunks.push(chunk);
    });
    req.on("end", () => {
      const raw = Buffer.concat(chunks).toString("utf8").trim();
      if (!raw) return resolve({});
      try {
        resolve(JSON.parse(raw));
      } catch {
        reject(new Error("Invalid JSON body"));
      }
    });
    req.on("error", reject);
  });
}

function sendJson(res, status, data) {
  const body = JSON.stringify(data);
  res.writeHead(status, {
    "Content-Type": "application/json; charset=utf-8",
    "Cache-Control": "no-store",
  });
  res.end(body);
}

export function createAppServer(options = {}) {
  const bundledDataDir = options.bundledDataDir || DEFAULT_BUNDLED_DATA_DIR;
  const publicDir = options.publicDir || DEFAULT_PUBLIC_DIR;
  const opponentsPath = options.opponentsPath || DEFAULT_OPPONENTS_PATH;
  const optimizerVersion = String(options.optimizerVersion ?? OPTIMIZER_VERSION);
  const requestedDataDir = options.dataDir || process.env.DATA_DIR || "/data";

  const activeDataDir = ensureDataDir(requestedDataDir, bundledDataDir);
  const collectionFile = path.join(activeDataDir, "collection.json");
  const resultsFile = path.join(activeDataDir, "latest-results.json");

  const cards = options.cards
    ? options.cards
    : JSON.parse(readFileSync(path.join(bundledDataDir, "cards.json"), "utf8"));
  const opponents = options.opponents
    ? options.opponents
    : JSON.parse(readFileSync(opponentsPath, "utf8"));

  const cardsHash = hashJsonData(cards);
  const opponentsHash = hashJsonData(opponents);
  const cardById = new Map(cards.map((c) => [c.id, c]));

  const cardLookup = new Map();
  for (const card of cards) {
    cardLookup.set(card.id, card);
    cardLookup.set(normalizeKey(card.id), card);
    if (card.displayName) cardLookup.set(normalizeKey(card.displayName), card);
    if (card.name && !card.subname) cardLookup.set(normalizeKey(card.name), card);
    if (card.name && card.subname) {
      cardLookup.set(normalizeKey(`${card.name} ${card.subname}`), card);
      cardLookup.set(normalizeKey(`${card.name}: ${card.subname}`), card);
      cardLookup.set(normalizeKey(`${card.name} - ${card.subname}`), card);
    }
  }

  function sanitizeCounts(rawCounts) {
    const clean = {};
    if (!rawCounts || typeof rawCounts !== "object") return clean;
    for (const [id, val] of Object.entries(rawCounts)) {
      if (!cardById.has(id)) continue;
      const n = Math.max(0, Math.min(99, Math.floor(Number(val) || 0)));
      if (n > 0) clean[id] = n;
    }
    return clean;
  }

  const initialCollectionHash = (() => {
    const seedPath = path.join(bundledDataDir, "initial-collection.json");
    if (!existsSync(seedPath)) return null;
    try {
      const seed = JSON.parse(readFileSync(seedPath, "utf8"));
      return computeCollectionHash(sanitizeCounts(seed.counts));
    } catch {
      return null;
    }
  })();

  function buildCollectionPayload(state) {
    const counts = sanitizeCounts(state.counts);
    const collectionLegends = {};
    const collectionMain = {};
    let totalLegends = 0;
    let totalMain = 0;

    for (const id of Object.keys(counts).sort()) {
      const card = cardById.get(id);
      const n = counts[id];
      if (card.type === "Legend") {
        collectionLegends[id] = n;
        totalLegends += n;
      } else {
        collectionMain[id] = n;
        totalMain += n;
      }
    }

    return {
      updatedAt: state.updatedAt || new Date().toISOString(),
      sha256: computeCollectionHash(counts),
      totalLegends,
      totalMain,
      counts,
      collectionLegends,
      collectionMain,
    };
  }

  function loadCollection() {
    if (!existsSync(collectionFile)) {
      const seedPath = path.join(bundledDataDir, "initial-collection.json");
      const seed = existsSync(seedPath)
        ? JSON.parse(readFileSync(seedPath, "utf8"))
        : { counts: {} };
      const initial = {
        updatedAt: new Date().toISOString(),
        counts: sanitizeCounts(seed.counts),
      };
      atomicWriteJson(collectionFile, initial);
      return initial;
    }
    const parsed = JSON.parse(readFileSync(collectionFile, "utf8"));
    return {
      updatedAt: parsed.updatedAt || new Date().toISOString(),
      counts: sanitizeCounts(parsed.counts),
    };
  }

  function saveCollection(counts) {
    const state = {
      updatedAt: new Date().toISOString(),
      counts: sanitizeCounts(counts),
    };
    atomicWriteJson(collectionFile, state);
    return buildCollectionPayload(state);
  }

  function loadResults() {
    if (!existsSync(resultsFile)) return null;
    try {
      return JSON.parse(readFileSync(resultsFile, "utf8"));
    } catch {
      return null;
    }
  }

  function buildResultsPayload(stored, collection) {
    const freshness = evaluateResultsFreshness(stored, {
      collectionHash: collection.sha256,
      collectionLegends: collection.collectionLegends,
      collectionMain: collection.collectionMain,
      cardById,
      initialCollectionHash,
      optimizerVersion,
      cardsHash,
      opponentsHash,
    });

    const status = freshness.status === "current" ? "ok" : freshness.status;
    const payload = { ...stored, status, freshness };
    if (status === "missing") payload.empty = true;
    if (status !== "ok" && status !== "legacy") {
      payload.champion = null;
      payload.topDecks = [];
    }
    return payload;
  }

  function resolveCardByName(rawName) {
    const norm = normalizeKey(rawName);
    if (!norm) return null;
    if (cardLookup.has(norm)) return cardLookup.get(norm);
    const matches = cards.filter((c) => {
      const d = normalizeKey(c.displayName);
      const n = normalizeKey(c.name);
      return d === norm || n === norm;
    });
    if (matches.length === 1) return matches[0];
    return null;
  }

  function parseBulkLines(text) {
    const lines = String(text || "").split(/\r?\n/);
    const matched = [];
    const unmatched = [];

    for (const rawLine of lines) {
      const line = rawLine.trim();
      if (!line || line.startsWith("#") || line.startsWith("//")) continue;
      // Match formats: "3 Delamain Cab", "3x Delamain Cab", "Delamain Cab x3", "Delamain Cab"
      let qty = 1;
      let namePart = line;
      const prefixMatch = line.match(/^(\d+)\s*[xX]?\s+(.+)$/);
      const suffixMatch = line.match(/^(.+?)\s+[xX](\d+)$/);
      if (prefixMatch) {
        qty = Number(prefixMatch[1]);
        namePart = prefixMatch[2].trim();
      } else if (suffixMatch) {
        qty = Number(suffixMatch[2]);
        namePart = suffixMatch[1].trim();
      }
      // Strip trailing set/number annotations like "(WTNC 106)" or "[106]"
      namePart = namePart.replace(/\s*[\(\[][^)\]]+[\)\]]\s*$/, "").trim();

      const card = resolveCardByName(namePart);
      if (card && Number.isFinite(qty) && qty > 0) {
        matched.push({ id: card.id, displayName: card.displayName, qty });
      } else {
        unmatched.push(line);
      }
    }
    return { matched, unmatched };
  }

  // Initialize data files on startup: seed initial-results.json ONLY when bootstrapping a fresh collection
  // Write the seed first so a failed seed write leaves bootstrap retryable.
  if (!existsSync(collectionFile) && !existsSync(resultsFile)) {
    const seedPath = path.join(bundledDataDir, "initial-results.json");
    if (existsSync(seedPath)) {
      const seed = JSON.parse(readFileSync(seedPath, "utf8"));
      atomicWriteJson(resultsFile, seed);
    }
  }

  loadCollection();

  let artCache = { fetchedAt: 0, count: 0, urls: {} };
  let artInFlight = null;

  async function fetchArtPage(offset) {
    const res = await fetch(`${ART_API_BASE}?offset=${offset}&limit=${ART_PAGE_LIMIT}`, {
      headers: { Accept: "application/json", "User-Agent": "cyberpunk-tcg-lab/1.0" },
      signal: AbortSignal.timeout(12000),
    });
    if (!res.ok) throw new Error(`netdeck.gg HTTP ${res.status}`);
    return res.json();
  }

  async function refreshArtCache() {
    const initialOffsets = [0, 60, 120];
    const pages = await Promise.all(initialOffsets.map((o) => fetchArtPage(o)));
    const total = Math.max(
      ...pages.map((p) => Number(p?.total || 0)),
      0,
    );
    if (total > 180) {
      const extraOffsets = [];
      for (let o = 180; o < total; o += ART_PAGE_LIMIT) extraOffsets.push(o);
      const extraPages = await Promise.all(extraOffsets.map((o) => fetchArtPage(o)));
      pages.push(...extraPages);
    }

    const byExternalId = new Map();
    for (const page of pages) {
      const items = Array.isArray(page?.items) ? page.items : [];
      for (const item of items) {
        if (item?.external_id && item?.image_url) {
          byExternalId.set(item.external_id, item.image_url);
        }
      }
    }

    const urls = {};
    for (const card of cards) {
      if (card.eid && byExternalId.has(card.eid)) {
        urls[card.id] = byExternalId.get(card.eid);
      }
    }

    artCache = {
      fetchedAt: Date.now(),
      count: Object.keys(urls).length,
      urls,
    };
    return artCache;
  }

  async function getCardArt(force = false) {
    const now = Date.now();
    const age = now - artCache.fetchedAt;
    const isFresh = artCache.fetchedAt > 0 && age < ART_STALE_MS;
    const canForce = force && (artCache.fetchedAt === 0 || age >= ART_FORCE_COOLDOWN_MS);

    if (isFresh && !canForce) {
      return {
        fetchedAt: new Date(artCache.fetchedAt).toISOString(),
        count: artCache.count,
        urls: artCache.urls,
      };
    }

    if (!artInFlight) {
      artInFlight = refreshArtCache().finally(() => {
        artInFlight = null;
      });
    }

    try {
      const data = await artInFlight;
      return {
        fetchedAt: new Date(data.fetchedAt).toISOString(),
        count: data.count,
        urls: data.urls,
      };
    } catch (err) {
      return {
        fetchedAt: artCache.fetchedAt ? new Date(artCache.fetchedAt).toISOString() : null,
        count: artCache.count,
        urls: artCache.urls,
        error: err?.message || "Failed to fetch card art",
      };
    }
  }

  const indexHtml = readFileSync(path.join(publicDir, "index.html"), "utf8");
  const uiSyncJs = readFileSync(path.join(publicDir, "ui-sync.mjs"), "utf8");

  const server = http.createServer(async (req, res) => {
    try {
      const url = new URL(req.url || "/", `http://${req.headers.host || "localhost"}`);
      const pathname = url.pathname;

      if (req.method === "GET" && (pathname === "/healthz" || pathname === "/livez")) {
        return sendJson(res, 200, { ok: true, cards: cards.length, dataDir: activeDataDir });
      }

      if (req.method === "GET" && (pathname === "/" || pathname === "/index.html")) {
        res.writeHead(200, { "Content-Type": "text/html; charset=utf-8" });
        return res.end(indexHtml);
      }

      if (req.method === "GET" && pathname === "/ui-sync.mjs") {
        res.writeHead(200, {
          "Content-Type": "text/javascript; charset=utf-8",
          "Cache-Control": "no-cache",
        });
        return res.end(uiSyncJs);
      }

      if (req.method === "GET" && pathname === "/api/cards") {
        return sendJson(res, 200, { count: cards.length, cards });
      }

      if (req.method === "GET" && pathname === "/api/art") {
        const force = url.searchParams.get("force") === "1";
        const payload = await getCardArt(force);
        return sendJson(res, 200, payload);
      }

      if (req.method === "GET" && pathname === "/api/collection") {
        const state = loadCollection();
        return sendJson(res, 200, buildCollectionPayload(state));
      }

      if (req.method === "POST" && pathname === "/api/card") {
        const body = await readJsonBody(req);
        const id = String(body.id || "");
        if (!cardById.has(id)) {
          return sendJson(res, 400, { error: `Unknown card id: ${id}` });
        }
        const state = loadCollection();
        const current = state.counts[id] || 0;
        let next = current;
        if (body.count !== undefined) {
          next = Math.max(0, Math.min(99, Math.floor(Number(body.count) || 0)));
        } else if (body.delta !== undefined) {
          next = Math.max(0, Math.min(99, current + Math.trunc(Number(body.delta) || 0)));
        } else {
          return sendJson(res, 400, { error: "Provide 'count' or 'delta'" });
        }
        if (next > 0) state.counts[id] = next;
        else delete state.counts[id];
        const payload = saveCollection(state.counts);
        const results = buildResultsPayload(loadResults(), payload);
        return sendJson(res, 200, { id, count: next, collection: payload, results });
      }

      if (req.method === "POST" && pathname === "/api/bulk-add") {
        const body = await readJsonBody(req);
        const { matched, unmatched } = parseBulkLines(body.text || "");
        const state = loadCollection();
        for (const item of matched) {
          state.counts[item.id] = Math.min(99, (state.counts[item.id] || 0) + item.qty);
        }
        const payload = saveCollection(state.counts);
        const results = buildResultsPayload(loadResults(), payload);
        return sendJson(res, 200, {
          addedCount: matched.reduce((acc, m) => acc + m.qty, 0),
          matched,
          unmatched,
          collection: payload,
          results,
        });
      }

      if (req.method === "GET" && (pathname === "/api/results" || pathname === "/api/snapshot")) {
        const collection = buildCollectionPayload(loadCollection());
        const results = buildResultsPayload(loadResults(), collection);
        return sendJson(res, 200, pathname === "/api/snapshot" ? { collection, results } : results);
      }

      if (req.method === "POST" && pathname === "/api/results") {
        const body = await readJsonBody(req, 4 * 1024 * 1024);
        if (!body || typeof body !== "object" || Array.isArray(body)) {
          return sendJson(res, 400, { error: "Invalid results payload" });
        }
        const currentCollection = buildCollectionPayload(loadCollection());
        if (!body.collectionHash || typeof body.collectionHash !== "string") {
          return sendJson(res, 400, { error: "Missing collection hash" });
        }
        if (body.collectionHash !== currentCollection.sha256) {
          return sendJson(res, 409, {
            error: "Collection changed during optimization",
            code: "COLLECTION_CHANGED",
            reportCollectionHash: body.collectionHash,
            currentCollectionHash: currentCollection.sha256,
          });
        }
        const { freshness: _ignoredFreshness, ...rest } = body;
        const stored = {
          ...rest,
          receivedAt: new Date().toISOString(),
        };
        const results = buildResultsPayload(stored, currentCollection);
        if (!results.freshness.isCurrent) {
          return sendJson(res, 422, { error: "Invalid or incompatible optimization result" });
        }
        atomicWriteJson(resultsFile, stored);
        return sendJson(res, 200, {
          ok: true,
          receivedAt: stored.receivedAt,
          results,
        });
      }

      return sendJson(res, 404, { error: "Not found" });
    } catch (err) {
      return sendJson(res, 500, { error: err?.message || "Internal server error" });
    }
  });

  return {
    server,
    dataDir: activeDataDir,
    collectionFile,
    resultsFile,
    cardsCount: cards.length,
    cardsHash,
    opponentsHash,
    initialCollectionHash,
  };
}

if (process.argv[1] && path.resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
  const { server, dataDir, cardsCount } = createAppServer();
  server.listen(PORT, HOST, () => {
    console.log(
      `[cyberpunk-tcg-lab] listening on http://${HOST}:${PORT} (dataDir=${dataDir}, cards=${cardsCount})`,
    );
  });
}
