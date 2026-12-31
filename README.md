# Cyberpunk TCG Lab

Collection tracker and automated deck optimizer for the Cyberpunk Trading Card Game.

## Features

- **150-Card Catalog & Collection Tracker:** Mobile-first dark UI with instant search, color/type/owned filters, tap-friendly `−`/`+` counters, bulk booster pull paste (`3 Delamain Cab` / Choom.gg format), and JSON/TXT export.
- **Automated Deck Optimizer:** Runs `sim/auto-optimize.mjs` against `sim/fleet-worker.mjs` and `sim/opponents-11.json` whenever the stored `/api/results` report is missing, legacy, or does not match the current collection, simulation settings, cards, opponents, or optimizer version, posting the updated result back to the web UI.
- **Single Multi-Arch Container:** Published to `ghcr.io/afaskar/cyberpunk-tcg-lab` (`linux/amd64`, `linux/arm64`).

## Local Development

```bash
DATA_DIR=./tmp-data PORT=3000 npm start
```

Open `http://localhost:3000`.

## API Endpoints

- `GET /healthz` — Liveness/readiness health check
- `GET /api/cards` — Full 150-card catalog
- `GET /api/collection` — Owned collection counts, totals, and `sha256` hash
- `POST /api/card` — Update a card (`{ "id": "...", "delta": 1 }` or `{ "id": "...", "count": 3 }`)
- `POST /api/bulk-add` — Bulk add booster pulls (`{ "text": "3 Delamain Cab\n2 Floor It" }`)
- `GET /api/results` — Latest automated optimization report and champion decklist
- `POST /api/results` — Store updated optimization results

## Scheduled Optimizer

```bash
TRACKER_URL=http://127.0.0.1:3000 node sim/auto-optimize.mjs --force
```

Environment variables:
- `TRACKER_URL`: Base URL of the tracker service
- `FORCE`: Set `FORCE=1` (or pass `--force`) to recompute even when the stored result is already fresh
- `SIM_BOT`: Bot tier (`medium`, `hard-main`, default `medium`)
- `SIM_THREADS`: Worker threads (default up to 4; does not affect freshness fingerprint)
- `SIM_POPULATION`: Evolutionary population per trio (default `12`)
- `SIM_GENERATIONS`: Generations per trio (default `4`)
- `SIM_GAMES_PER_OPP`: Games per opponent per generation (default `4`)
- `SIM_FINAL_GAMES_PER_OPP`: Final evaluation games per opponent (default `12`)
- `SIM_CACHE`: Set `SIM_CACHE=0` (or pass `--no-cache`) to disable exact-input per-deck evaluation caching
- `SIM_CACHE_PATH`: Optional path for bounded, single-writer disposable deck evaluation cache (defaults to `$DATA_DIR/deck-eval-cache.json` when `DATA_DIR` is set; in distributed mode, only the coordinator reads/writes it)

> **Deck evaluation cache:** Each viable Legend trio seeds its evolutionary RNG deterministically from its own `(legends, pool)` rather than the full collection hash, while keeping per-generation seeds (`10000 + gen * 1000`, non-overlapping for typical game counts where `gamesPerOpp * opponents.length <= 1000`) so elites are re-evaluated on fresh seeds without overfitting. Cross-run reuse requires setting `DATA_DIR` or `SIM_CACHE_PATH` (otherwise caching is in-memory only). Unchanged trios (e.g. after adding off-color cards or a new Legend) reuse cached exact-input evaluations across both local and distributed runs. The cache file is bounded (`25,000` LRU entries), single-writer, and disposable.

## Distributed Optimization

For multi-node execution across Kubernetes pods and optional standalone ARM64 Linux hosts over a private VPN, run the optimizer in coordinator mode and attach pull workers:

```bash
# Coordinator (only the coordinator reads /api/collection and posts /api/results;
# set DISTRIBUTED_CHECKPOINT_FILE or DATA_DIR to enable durable restart checkpoints)
TRACKER_URL=http://127.0.0.1:3000 \
COORDINATOR_HOST=0.0.0.0 \
COORDINATOR_PORT=3100 \
DISTRIBUTED_CHECKPOINT_FILE=./tmp-optimizer-checkpoint.json \
DISTRIBUTED_AUTH_TOKEN="replace-with-shared-secret" \
npm run optimize:distributed

# Pull worker on a remote host/pod (use an https:// TLS proxy endpoint, or http:// with
# WORKER_ALLOW_INSECURE_HTTP=1 only over an encrypted private VPN/mesh; local workers on
# the same host may use http://127.0.0.1:3100)
COORDINATOR_URL=https://coordinator.example \
DISTRIBUTED_AUTH_TOKEN="replace-with-shared-secret" \
WORKER_THREADS=2 \
npm run worker
```

See [docs/distributed-optimization.md](docs/distributed-optimization.md) for architecture, durable checkpointing, lease retries, CPU limits, Kubernetes manifests, standalone ARM64 VPN setup, and benchmarks (`npm run benchmark`).
