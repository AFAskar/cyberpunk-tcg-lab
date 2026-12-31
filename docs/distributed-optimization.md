# Distributed Deck Optimization

Cyberpunk TCG Lab supports optional distributed optimization so multiple worker nodes (Kubernetes pods and standalone ARM64/x86_64 Linux hosts over a private VPN) can execute simulation batches in parallel while preserving **bit-for-bit identical deterministic results**, collection freshness guarantees, and local fallback.

## Architecture

```text
                       ┌────────────────────────────┐
                       │  Tracker Web App / API     │
                       │  (src/server.mjs :3000)    │
                       └─────────────▲──────────────┘
                                     │ GET /api/collection, /api/results
                                     │ POST /api/results  (ONLY coordinator publishes)
                       ┌─────────────┴──────────────┐
                       │  Distributed Coordinator   │
                       │  (sim/auto-optimize.mjs    │
                       │   --distributed :3100)     │
                       │  • Durable checkpoint JSON │
                       │  • Lease/heartbeat queue   │
                       │  • Bearer auth + version   │
                       │  • Optional local fallback │
                       └───▲────────────────────▲───┘
                           │ Bearer token       │ Bearer token (over private VPN)
            ┌──────────────┴────────┐      ┌────┴─────────────────────────┐
            │ Kubernetes Pull       │      │ Standalone ARM64 Linux Pull  │
            │ Workers (Deployment)  │      │ Worker (Docker or systemd)   │
            │ (sim/worker-agent.mjs)│      │ (sim/worker-agent.mjs)       │
            └───────────────────────┘      └──────────────────────────────┘
```

### Core Guarantees

- **Bit-for-bit determinism:** Evolution runs trio-by-trio and generation-by-generation in the exact same RNG order as local mode (`mulberry32`). Within each generation and within final evaluation, independent deck/opponent/game batches are split with exact `baseSeed` offsets and even-aligned game slices (`startGame % 2 === 0`) so every game seed and first-player turn order matches `sim/fleet-worker.mjs` locally.
- **Only coordinator publishes:** Pull workers never access `TRACKER_URL` or `POST /api/results`. Only the coordinator reads `/api/collection`, checks freshness, monitors for mid-run collection changes, and publishes `/api/results`.
- **Durable checkpoints:** When `DISTRIBUTED_CHECKPOINT_FILE` or `DATA_DIR` is set, the coordinator atomically persists progress (`rngState`, `trioIndex`, `generation`, `population`, `candidates`, and per-task completed batch results) to `DISTRIBUTED_CHECKPOINT_FILE` (defaulting to `${DATA_DIR}/optimizer-checkpoint.json` when `DATA_DIR` is set). If neither variable is set in a native run, checkpointing is disabled. On restart, matching fingerprints and engine compatibility stamps resume from the last completed task; changed collections or settings discard the stale checkpoint automatically.
- **Lost worker recovery & dedup:** Every claimed batch gets a unique `leaseId` and TTL (`DISTRIBUTED_LEASE_TTL_MS`). Workers renew leases via periodic heartbeats. Lost workers expire and are re-queued automatically. Late results from expired leases are rejected (`409`), duplicate retries for the winning lease are acknowledged idempotently (`200 duplicate: true`), and results are stored by `taskId` so counts can never be double-added.
- **Worker version safety:** Workers send a compatibility stamp (`protocolVersion`, `optimizerVersion`, SHA-256 of `sim/fleet-worker.mjs`, `cardsHash`, and `opponentsHash`). Mismatched workers receive `409 VERSION_MISMATCH`.
- **Authenticated access:** Non-loopback coordinator binds fail closed unless `DISTRIBUTED_AUTH_TOKEN` (or `DISTRIBUTED_AUTH_TOKEN_FILE`) is configured. All `/api/distributed/*` endpoints verify `Authorization: Bearer <token>` using constant-time comparison.
- **Local fallback:** Running `sim/auto-optimize.mjs` without `--distributed` / `OPTIMIZER_MODE=distributed` executes locally as before. Even in distributed mode, if no remote workers connect within `DISTRIBUTED_LOCAL_FALLBACK_MS` (default 30s), the coordinator automatically starts an embedded local worker so scheduled runs never stall.

## Configuration Reference

### Coordinator (`node sim/auto-optimize.mjs --distributed`)

| Variable | Default | Description |
| --- | --- | --- |
| `TRACKER_URL` | `http://127.0.0.1:3000` | Tracker API base URL |
| `OPTIMIZER_MODE` / `DISTRIBUTED` | `local` / unset | Set `OPTIMIZER_MODE=distributed` or `DISTRIBUTED=1` (or pass `--distributed`) |
| `COORDINATOR_HOST` | `127.0.0.1` | Bind address (`0.0.0.0` in Kubernetes) |
| `COORDINATOR_PORT` | `3100` | Coordinator HTTP listen port |
| `DISTRIBUTED_AUTH_TOKEN` | _(required if non-loopback)_ | Shared Bearer token for pull workers |
| `DISTRIBUTED_AUTH_TOKEN_FILE` | unset | Path to file containing shared Bearer token |
| `DISTRIBUTED_CHECKPOINT_FILE` | unset (`${DATA_DIR}/optimizer-checkpoint.json` when `DATA_DIR` is set; disabled if neither is set) | Durable checkpoint path. Set it (or `DATA_DIR`) for native runs that must resume after a restart |
| `DISTRIBUTED_CHECKPOINT_INTERVAL_MS` | `3000` | Minimum interval between mid-stage checkpoint flushes |
| `DISTRIBUTED_TARGET_GAMES` | `44` | Target games per batch (44 = 1 deck × 11 opps × 4 games in evolution; ~3 batches/deck in 12-game final eval) |
| `DISTRIBUTED_LEASE_TTL_MS` | `60000` | Task lease timeout before re-queuing lost workers |
| `DISTRIBUTED_HEARTBEAT_MS` | `leaseTtl / 4` | Suggested worker heartbeat interval |
| `DISTRIBUTED_COLLECTION_CHECK_MS` | `15000` | Interval to poll tracker for mid-run collection changes |
| `DISTRIBUTED_MAX_TASK_ATTEMPTS` | `8` | Maximum claim attempts per task across retries |
| `DISTRIBUTED_MAX_TASK_FAILURES` | `4` | Maximum explicit execution failures per task |
| `COORDINATOR_LOCAL_WORKER` | `0` | Set `1` to also run an embedded local worker alongside remote workers |
| `COORDINATOR_LOCAL_THREADS` | `SIM_THREADS` | Thread count for the embedded local worker / fallback |
| `DISTRIBUTED_LOCAL_FALLBACK_MS` | `30000` | Delay before starting local fallback when no remote worker connects (`0` disables) |

### Pull Worker (`node sim/worker-agent.mjs`)

| Variable | Default | Description |
| --- | --- | --- |
| `COORDINATOR_URL` | _(required)_ | Coordinator base URL (`https://...` via TLS proxy/mesh, `http://127.0.0.1:...` locally, or `http://...` with `WORKER_ALLOW_INSECURE_HTTP=1` only over an encrypted tunnel) |
| `WORKER_ALLOW_INSECURE_HTTP` | `0` | Set `1` to allow non-loopback `http://` `COORDINATOR_URL` **only** when traffic is already protected by an encrypted private VPN (e.g., WireGuard/Tailscale) or encrypted cluster CNI |
| `DISTRIBUTED_AUTH_TOKEN` | unset | Shared Bearer token (or use `DISTRIBUTED_AUTH_TOKEN_FILE`) |
| `WORKER_ID` | `<host>-<pid>-<rand>` | Unique worker identifier |
| `WORKER_THREADS` / `SIM_THREADS` | `min(4, cgroup CPU limit)` | Simulation threads per batch (budgeted with `WORKER_CONCURRENCY` so `concurrency × threads <= effective cgroup CPU limit`) |
| `WORKER_CONCURRENCY` | `1` | Simultaneous claimed batches per worker process (`1` recommended; clamped so total threads stay within CPU limits) |
| `WORKER_NICE` | unset | Optional POSIX nice value (e.g., `10` on shared hosts) |
| `WORKER_TASK_TIMEOUT_MS` | `max(5 × leaseTtl, 300000)` | Hard per-batch execution deadline; hung sim children are terminated and released for retry |
| `WORKER_POLL_MS` | `2000` | Poll interval when idle |
| `WORKER_MAX_POLL_MS` | `15000` | Max poll backoff when coordinator is idle/unreachable |
| `WORKER_RUN_ONCE` | `0` | Set `1` to exit cleanly when no run is active |
| `WORKER_FAIL_FAST` | `0` | Set `1` to exit immediately on 401 auth or 409 version mismatch |

## Kubernetes Deployment Example

The single multi-arch container image (`ghcr.io/afaskar/cyberpunk-tcg-lab:latest`, `linux/amd64` + `linux/arm64`) runs the tracker, coordinator, and pull workers.

### 1. Shared Secret

```yaml
apiVersion: v1
kind: Secret
metadata:
  name: cyberpunk-tcg-distributed-auth
type: Opaque
stringData:
  token: "replace-with-32-byte-random-hex-token"
```

### 2. Coordinator PVC, Service & CronJob

The coordinator listens on plain HTTP (`COORDINATOR_PORT`, default `3100`). In production, terminate TLS in front of the `cyberpunk-tcg-coordinator` Service (via an internal HTTPS ingress, sidecar proxy, or encrypted service mesh) so bearer tokens are never sent in cleartext. Alternatively, if your cluster CNI or private VPN tunnel encrypts all node-to-node traffic, remote workers may explicitly opt in with `WORKER_ALLOW_INSECURE_HTTP=1`.

```yaml
apiVersion: v1
kind: PersistentVolumeClaim
metadata:
  name: cyberpunk-tcg-optimizer-checkpoint
spec:
  accessModes:
    - ReadWriteOnce
  resources:
    requests:
      storage: 1Gi
---
apiVersion: v1
kind: Service
metadata:
  name: cyberpunk-tcg-coordinator
spec:
  selector:
    app: cyberpunk-tcg-coordinator
  ports:
    - name: http
      port: 3100
      targetPort: 3100
---
apiVersion: batch/v1
kind: CronJob
metadata:
  name: cyberpunk-tcg-optimizer
spec:
  schedule: "0 */6 * * *"
  concurrencyPolicy: Forbid
  jobTemplate:
    spec:
      activeDeadlineSeconds: 43200
      template:
        metadata:
          labels:
            app: cyberpunk-tcg-coordinator
        spec:
          restartPolicy: OnFailure
          securityContext:
            runAsUser: 1000
            runAsGroup: 1000
            fsGroup: 1000
          containers:
            - name: coordinator
              image: ghcr.io/afaskar/cyberpunk-tcg-lab:latest
              command: ["node", "sim/auto-optimize.mjs", "--distributed"]
              ports:
                - containerPort: 3100
              env:
                - name: TRACKER_URL
                  value: "http://cyberpunk-tcg-tracker:3000"
                - name: COORDINATOR_HOST
                  value: "0.0.0.0"
                - name: COORDINATOR_PORT
                  value: "3100"
                - name: DATA_DIR
                  value: "/data"
                - name: SIM_BOT
                  value: "medium"
                - name: COORDINATOR_LOCAL_WORKER
                  value: "1"
                - name: COORDINATOR_LOCAL_THREADS
                  value: "2"
                - name: DISTRIBUTED_AUTH_TOKEN_FILE
                  value: "/var/run/secrets/distributed/token"
              resources:
                requests:
                  cpu: "250m"
                  memory: "256Mi"
                limits:
                  cpu: "2"
                  memory: "1Gi"
              volumeMounts:
                - name: checkpoint-data
                  mountPath: /data
                - name: auth-token
                  mountPath: /var/run/secrets/distributed
                  readOnly: true
          volumes:
            - name: checkpoint-data
              persistentVolumeClaim:
                claimName: cyberpunk-tcg-optimizer-checkpoint
            - name: auth-token
              secret:
                secretName: cyberpunk-tcg-distributed-auth
```

### 3. Kubernetes Pull Workers

Deploy pull workers across cluster nodes with explicit CPU limits so simulation never starves co-located services. `worker-agent.mjs` automatically reads the container's cgroup CPU limit and caps `WORKER_THREADS` accordingly.

```yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: cyberpunk-tcg-sim-worker
spec:
  replicas: 2
  selector:
    matchLabels:
      app: cyberpunk-tcg-sim-worker
  template:
    metadata:
      labels:
        app: cyberpunk-tcg-sim-worker
    spec:
      topologySpreadConstraints:
        - maxSkew: 1
          topologyKey: kubernetes.io/hostname
          whenUnsatisfiable: ScheduleAnyway
          labelSelector:
            matchLabels:
              app: cyberpunk-tcg-sim-worker
      containers:
        - name: worker
          image: ghcr.io/afaskar/cyberpunk-tcg-lab:latest
          command: ["node", "sim/worker-agent.mjs"]
          env:
            - name: COORDINATOR_URL
              # Point to the TLS-terminating ingress/proxy or encrypted service-mesh endpoint in front of port 3100.
              # If your cluster CNI encrypts pod-to-pod traffic and you connect directly to http://cyberpunk-tcg-coordinator:3100,
              # also set WORKER_ALLOW_INSECURE_HTTP="1".
              value: "https://coordinator.cluster.example"
            - name: DISTRIBUTED_AUTH_TOKEN_FILE
              value: "/var/run/secrets/distributed/token"
            - name: WORKER_THREADS
              value: "2"
            - name: WORKER_CONCURRENCY
              value: "1"
            - name: WORKER_NICE
              value: "10"
          resources:
            requests:
              cpu: "200m"
              memory: "256Mi"
            limits:
              cpu: "2"
              memory: "768Mi"
          volumeMounts:
            - name: auth-token
              mountPath: /var/run/secrets/distributed
              readOnly: true
      volumes:
        - name: auth-token
          secret:
            secretName: cyberpunk-tcg-distributed-auth
```

> **Important:** Keep all workers and the coordinator pinned to the **same image tag/digest** (e.g., `sha-...` or synchronized `:latest`). If an image drifts, the coordinator immediately rejects mismatched workers with `409 VERSION_MISMATCH`.

## Standalone ARM64 Linux Worker over Private VPN

An external ARM64 Linux host (outside Kubernetes) can join as a pull-only worker over a private VPN (WireGuard, Tailscale, etc.) without joining the cluster control plane or holding tracker write access.

> **Transport security:** The coordinator listens on plain HTTP on `COORDINATOR_PORT` (`3100`). Use either:
> 1. **TLS terminator (recommended):** Place an internal reverse proxy (e.g., Caddy, Nginx, or Ingress TLS) terminating HTTPS in front of `cyberpunk-tcg-coordinator:3100`, and point `COORDINATOR_URL` to `https://coordinator.vpn.example` (mount your internal CA and set `NODE_EXTRA_CA_CERTS` if using a private CA).
> 2. **Encrypted private VPN tunnel directly:** If the coordinator Service is reachable solely over an encrypted private VPN interface (such as WireGuard or Tailscale) without an intermediate TLS terminator, set `COORDINATOR_URL="http://coordinator.vpn.example:3100"` **and** `WORKER_ALLOW_INSECURE_HTTP="1"`.

### Option A: Docker (Recommended)

The container runs as non-root `USER node` (UID/GID `1000:1000`). Store the shared token in a file readable by UID `1000` (`sudo chown 1000:1000 /etc/cyberpunk-tcg/worker.token && sudo chmod 600 /etc/cyberpunk-tcg/worker.token`), then run:

```bash
docker run -d \
  --name cyberpunk-tcg-worker \
  --restart unless-stopped \
  --cpus="3.0" \
  --memory="1g" \
  -v /etc/cyberpunk-tcg/worker.token:/run/secrets/token:ro \
  -e COORDINATOR_URL="https://coordinator.vpn.example" \
  -e DISTRIBUTED_AUTH_TOKEN_FILE="/run/secrets/token" \
  -e WORKER_THREADS="3" \
  -e WORKER_CONCURRENCY="1" \
  -e WORKER_NICE="10" \
  ghcr.io/afaskar/cyberpunk-tcg-lab:latest \
  node sim/worker-agent.mjs
```

If your private VPN terminates TLS with an internal CA, mount the CA certificate and set `NODE_EXTRA_CA_CERTS=/etc/ssl/certs/internal-ca.pem`.

### Option B: systemd Service (Native Node.js >= 22)

First create a dedicated unprivileged system account and grant it exclusive read access to the token file:

```bash
sudo useradd --system --no-create-home --shell /usr/sbin/nologin tcgworker
sudo chown tcgworker:tcgworker /etc/cyberpunk-tcg/worker.token
sudo chmod 600 /etc/cyberpunk-tcg/worker.token
```

Then create `/etc/systemd/system/cyberpunk-tcg-worker.service`:

```ini
[Unit]
Description=Cyberpunk TCG Lab Distributed Pull Worker
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
User=tcgworker
WorkingDirectory=/opt/cyberpunk-tcg-lab
Environment=COORDINATOR_URL=https://coordinator.vpn.example
Environment=DISTRIBUTED_AUTH_TOKEN_FILE=/etc/cyberpunk-tcg/worker.token
Environment=WORKER_THREADS=3
Environment=WORKER_CONCURRENCY=1
Environment=WORKER_NICE=10
ExecStart=/usr/bin/node /opt/cyberpunk-tcg-lab/sim/worker-agent.mjs
Restart=always
RestartSec=5
Nice=10
CPUQuota=300%
MemoryMax=1G
NoNewPrivileges=true
PrivateTmp=true
ProtectSystem=strict

[Install]
WantedBy=multi-user.target
```

Enable and start:

```bash
sudo systemctl daemon-reload
sudo systemctl enable --now cyberpunk-tcg-worker
```

## Local Benchmark

Run the synthetic local vs distributed benchmark (which also verifies bit-for-bit deterministic equivalence):

```bash
npm run benchmark
```
