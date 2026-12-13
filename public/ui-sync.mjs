export function describeResultsView(r) {
  const status = r?.freshness?.status || "missing";
  const statusClass = `status-${status.replace(/_/g, "-")}`;
  const decklistText = r?.champion?.decklistText || "";
  const hasChampion = (status === "current" || status === "legacy") && Boolean(decklistText);
  const metaParts = [
    r?.simSettings?.bot && `Bot: ${r.simSettings.bot}`,
    r?.generatedAt && `Updated: ${new Date(r.generatedAt).toLocaleString()}`,
  ].filter(Boolean);

  const views = {
    stale: {
      badge: "Stale",
      tabTitle: "Champion deck is stale",
      title: "Champion Deck Out of Date",
      summary: r?.freshness?.reason || "The saved recommendation is out of date.",
      meta: "Re-run the optimizer to generate an up-to-date deck.",
    },
    no_viable_trio: {
      badge: "No Viable Trio",
      tabTitle: "No viable Legend trio",
      title: "No Viable Deck Available",
      summary:
        r?.summary ||
        r?.freshness?.reason ||
        "No viable Legend trios with at least 40 matching main-deck cards in the current collection.",
      meta: "Add at least 3 Legends and 40 matching-color main-deck cards (max 3 copies per card), then re-run the optimizer.",
    },
    missing: {
      badge: "No Results",
      tabTitle: "",
      title: "No Optimization Results Yet",
      summary: r?.freshness?.reason || "No optimization results available yet.",
      meta: "Run the optimizer once your collection has at least 3 Legends and 40 matching main-deck cards.",
    },
    legacy: {
      badge: "Legacy Report",
      tabTitle: "Legacy report (pending optimization)",
      title: `Legacy Report — ${r?.champion?.name || "Previous Deck"}`,
      summary: r?.summary || `Updated ${r?.generatedAt || ""}`,
      meta:
        r?.freshness?.reason ||
        "Legacy report from before optimizer fingerprinting; waiting for a fresh optimization run.",
    },
    current: {
      badge: "Current",
      tabTitle: "Champion deck is up to date",
      title: `🏆 ${r?.champion?.name || "Latest Recommended Deck"}`,
      summary: r?.summary || `Updated ${r?.generatedAt || ""}`,
      meta: metaParts.join(" · "),
    },
  };

  const key = status === "stale" || status === "no_viable_trio" ? status : hasChampion ? status : "missing";
  return { status, statusClass, hasChampion, decklistText: hasChampion ? decklistText : "", ...views[key] };
}

export function createSyncController({
  state,
  fetchImpl = (...args) => fetch(...args),
  timeoutSignal = (ms) => AbortSignal.timeout(ms),
  onCardsLoaded = () => {},
  onResults = () => {},
  onCardsChanged = () => {},
  onCardUpdated = () => {},
  onToast = () => {},
  onBulkFeedback = () => {},
  clearBulkIfUnchanged = () => {},
} = {}) {
  // Serialize collection/result requests so an older refresh cannot overwrite a newer edit.
  let pending = Promise.resolve();
  function inOrder(operation) {
    const result = pending.then(operation);
    pending = result.catch(() => {});
    return result;
  }

  async function readJson(url) {
    const res = await fetchImpl(url, { signal: timeoutSignal(8000) });
    if (!res.ok) throw new Error("HTTP " + res.status);
    return res.json();
  }

  function applySnapshot(data) {
    state.collection = data.collection;
    state.counts = { ...data.collection.counts };
    state.results = data.results;
    onResults();
  }

  return {
    loadInitial: () =>
      inOrder(async () => {
        const [cardsRes, snapshot] = await Promise.all([readJson("/api/cards"), readJson("/api/snapshot")]);
        state.cards = cardsRes.cards || [];
        onCardsLoaded(state.cards);
        applySnapshot(snapshot);
        onCardsChanged();
      }),

    refreshResults: () =>
      inOrder(async () => {
        try {
          applySnapshot(await readJson("/api/snapshot"));
          onCardsChanged();
        } catch {
          onToast("Could not refresh the collection and results. Please try again.");
        }
      }),

    adjustCard: (id, delta) =>
      inOrder(async () => {
        const prev = state.counts[id] || 0;
        const next = Math.max(0, Math.min(99, prev + delta));
        if (next === prev) return;
        if (next > 0) state.counts[id] = next;
        else delete state.counts[id];
        onCardUpdated(id, { optimistic: true });
        try {
          const res = await fetchImpl("/api/card", {
            method: "POST",
            headers: { "Content-Type": "application/json" },
            body: JSON.stringify({ id, delta }),
          });
          const data = await res.json();
          if (!res.ok) throw new Error(data.error || "Update failed");
          applySnapshot(data);
          onCardUpdated(id, { optimistic: false });
        } catch (err) {
          if (prev > 0) state.counts[id] = prev;
          else delete state.counts[id];
          onCardsChanged();
          onToast("Error: " + err.message);
        }
      }),

    submitBulk: (text) =>
      inOrder(async () => {
        try {
          const res = await fetchImpl("/api/bulk-add", {
            method: "POST",
            headers: { "Content-Type": "application/json" },
            body: JSON.stringify({ text }),
          });
          const data = await res.json();
          if (!res.ok) {
            onBulkFeedback("Error: " + (data.error || "Failed"));
            return;
          }
          applySnapshot(data);
          onCardsChanged();
          const msg = `Added ${data.addedCount} cards (${data.matched.length} lines matched, ${data.unmatched.length} unmatched).`;
          onBulkFeedback(data.unmatched.length ? `${msg} Unmatched: ${data.unmatched.join(", ")}` : msg);
          if (data.unmatched.length === 0) {
            clearBulkIfUnchanged(text);
            onToast(msg);
          }
        } catch (err) {
          onBulkFeedback("Error: " + (err?.message || "Failed"));
        }
      }),
  };
}
