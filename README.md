# Cyberpunk TCG Lab

Collection tracker and automated deck optimizer for the Cyberpunk Trading Card Game.

## Features

- **150-Card Catalog & Collection Tracker:** Mobile-first dark UI with instant search, color/type/owned filters, tap-friendly `−`/`+` counters, bulk booster pull paste (`3 Delamain Cab` / Choom.gg format), and JSON/TXT export.
- **Automated Deck Optimizer:** Runs `sim/auto-optimize.mjs` against `sim/fleet-worker.mjs` and `sim/opponents-11.json` whenever the collection SHA-256 changes, posting the updated champion decklist back to the web UI.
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
TRACKER_URL=http://127.0.0.1:3000 DATA_DIR=./tmp-data node sim/auto-optimize.mjs --force
```

Environment variables:
- `TRACKER_URL`: Base URL of the tracker service
- `DATA_DIR`: Directory for `last-sim-hash.txt`
- `SIM_BOT`: Bot tier (`medium`, `hard-main`, default `medium`)
- `SIM_THREADS`: Worker threads (default up to 4)
- `SIM_POPULATION`: Evolutionary population per trio (default `12`)
- `SIM_GENERATIONS`: Generations per trio (default `4`)
- `SIM_GAMES_PER_OPP`: Games per opponent per generation (default `4`)
- `SIM_FINAL_GAMES_PER_OPP`: Final evaluation games per opponent (default `12`)
