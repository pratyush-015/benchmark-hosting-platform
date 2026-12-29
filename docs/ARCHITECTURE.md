# IICPC Summer Hackathon 2026
## Architecture Blueprint — Distributed Benchmarking & Hosting Platform

---

## 1. Executive Summary

This platform evaluates contestant-submitted trading infrastructure under peak market conditions. It containerizes and deploys exchange submissions in isolated sandboxes, then bombards them with a distributed fleet of realistic trading bots, captures granular telemetry, and streams live results to a ranked leaderboard.

**Core design goals:**
- **Security**: Zero-trust sandbox isolation — no submission escapes its container
- **Scale**: 500+ concurrent bots per run, horizontally scalable to thousands
- **Latency**: Sub-millisecond telemetry pipeline; p99 measurement accuracy to ±1µs
- **Correctness**: Automated price-time priority validation of every fill
- **Resilience**: No single point of failure; all services independently restartable

---

## 2. System Architecture Diagram

```
┌─────────────────────────────────────────────────────────────────────┐
│                        CONTESTANT                                    │
│     Browser  ──── HTTPS/WSS ────▶  Nginx (Reverse Proxy)           │
└────────────────────────────────────┬────────────────────────────────┘
                                     │
         ┌───────────────────────────▼─────────────────────────┐
         │              LEADERBOARD API  (:3000)                │
         │   • JWT Auth    • REST Gateway    • WebSocket Hub    │
         │   • Orchestrates full run lifecycle                  │
         └──────┬───────────────────┬──────────────────┬────────┘
                │                   │                  │
    ┌───────────▼──────┐  ┌─────────▼────────┐  ┌────▼──────────────┐
    │ SUBMISSION ENGINE│  │   BOT FLEET      │  │TELEMETRY INGESTER │
    │     (:3001)      │  │    (:3002)       │  │    (:3003)        │
    │                  │  │                  │  │                   │
    │ • Upload handler │  │ • Bot spawner    │  │ • Kafka consumer  │
    │ • Dockerfile gen │  │ • 5 personalities│  │ • p50/p90/p99     │
    │ • Docker build   │  │ • Ramp-up curve  │  │ • Fill validation │
    │ • CPU/mem limits │  │ • HTTP + WS bots │  │ • Score formula   │
    │ • Port registry  │  │ • Kafka producer │  │ • TimescaleDB     │
    └────────┬─────────┘  └────────┬─────────┘  └────────┬──────────┘
             │                     │                       │
    ┌────────▼────────────────────▼───────────────────────▼──────────┐
    │                    MESSAGE BUS  (Kafka)                          │
    │   Topics: telemetry-events · run-events · submission-events     │
    └──────────────────────────────────────────────────────────────────┘
             │                                             │
    ┌────────▼──────────────┐              ┌──────────────▼──────────┐
    │  TimescaleDB           │              │  Redis                  │
    │  (time-series metrics) │              │  (hot cache + pub/sub)  │
    │  • order_events        │              │  • active ports         │
    │  • run_metrics_snaps   │              │  • run status           │
    │  • leaderboard view    │              │  • leaderboard cache    │
    └────────────────────────┘              └─────────────────────────┘

    ┌───────────────────────────────────────────────────────────────────┐
    │            SANDBOX LAYER  (Docker-in-Docker)                      │
    │   sandbox-{id}                sandbox-{id}                        │
    │  ┌───────────────────┐       ┌───────────────────┐               │
    │  │  Contestant Code  │  ...  │  Contestant Code  │               │
    │  │  CPU: 2 cores     │       │  CPU: 2 cores     │               │
    │  │  RAM: 512MB       │       │  RAM: 512MB       │               │
    │  │  PID: 256 limit   │       │  PID: 256 limit   │               │
    │  │  CapDrop: ALL     │       │  CapDrop: ALL     │               │
    │  └───────────────────┘       └───────────────────┘               │
    └───────────────────────────────────────────────────────────────────┘
```

---

## 3. Service Breakdown

### 3.1 Submission & Sandboxing Engine (`:3001`)

**Responsibility**: Accept uploaded code, build a Docker image, deploy with strict resource isolation.

**Flow**:
```
Upload (multipart) → Language detection → Dockerfile generation →
docker build (no network) → docker run (resource-limited) →
port registration → Kafka event → DB record
```

**Security measures**:
| Control | Implementation |
|---|---|
| No network during build | `networkmode: none` on `docker build` |
| Non-root execution | `USER sandbox (uid 1001)` in Dockerfile |
| Capability drop | `CapDrop: ALL`, `CapAdd: NET_BIND_SERVICE` only |
| CPU isolation | `NanoCpus = 2 × 10⁹` (2 full cores) |
| Memory hard limit | `Memory = 512MB`, `MemorySwap = 512MB` (no swap) |
| PID limit | `PidsLimit: 256` (prevents fork bombs) |
| I/O throttling | `BlkioWeight: 300` |
| Ulimits | `nofile: 2048`, `nproc: 256` |

**Language support**: C++ (gcc -O2), Rust (cargo release), Go (go build), Python 3.11

---

### 3.2 Distributed Bot Fleet (`:3002`)

**Responsibility**: Spawn up to 500 concurrent bots that simulate realistic market participants.

**Bot personalities** (weighted random assignment):

| Personality | Weight | Limit % | Cancel % | Delay | Order Size |
|---|---|---|---|---|---|
| Market Maker | 25% | 90% | 30% | 10–60ms | 10–110 |
| Aggressive Taker | 20% | 20% | 5% | 5–25ms | 100–600 |
| HFT Spammer | 15% | 60% | 70% | 1–6ms | 1–11 |
| Institutional | 20% | 85% | 10% | 100–600ms | 1000–6000 |
| Retail | 20% | 50% | 20% | 500–2500ms | 5–55 |

**Ramp-up strategy**: Bots are spawned in batches of 50 over `BOT_RAMP_UP_SECONDS` (default: 10s) to simulate organic load growth, rather than a thundering herd.

**Telemetry per event**:
- `orderId`, `botId`, `botType`
- `latencyUs` (microseconds, wall-clock measured with `performance.now()`)
- `statusCode`, `acknowledged`
- `fillPrice`, `fillQty`

---

### 3.3 Telemetry & Validation Ingester (`:3003`)

**Responsibility**: Consume raw Kafka events, compute statistics, validate correctness, write to TimescaleDB.

**Percentile computation**: Rolling buffer of last 10,000 latency samples per run, sorted on-demand for p50/p90/p99. Trade-off: exact percentiles at low memory cost vs t-digest approximation.

**Correctness validation (price-time priority)**:
1. BUY fill price must be ≤ limit price
2. SELL fill price must be ≥ limit price
3. Consecutive fills must not violate monotonicity (±0.1% tolerance)

**Composite Score Formula (0–1000 points)**:

```
TPS Score      (300 pts) = min(300, log₁₀(max(1, tps)) / log₁₀(10000) × 300)
Latency Score  (300 pts) = max(0, 300 × (1 - log₁₀(max(0.1, p99_ms)) / log₁₀(10000)))
Correctness    (250 pts) = fill_accuracy × 250
Stability      (150 pts) = (1 - error_rate) × 150
```

Full score requires ~10,000 TPS, sub-100µs p99, 100% fill accuracy, and 0% errors.

**Storage**: TimescaleDB hypertables with automatic time-based partitioning. Continuous aggregates provide fast leaderboard queries.

---

### 3.4 Leaderboard API & WebSocket Gateway (`:3000`)

**Responsibility**: Central REST API, JWT auth, WebSocket fan-out, frontend serving.

**WebSocket protocol**:
```json
// Client → Server: subscribe to a run
{ "type": "subscribe", "runId": "uuid" }

// Server → Client: live metrics (every ~1s)
{ "type": "metrics_update", "runId": "uuid", "score": 842.3, "snap": { ... } }

// Server → Client: run finished
{ "type": "run_complete", "runId": "uuid", "score": 891.7 }

// Server → Client: leaderboard updated
{ "type": "leaderboard_refresh", "rows": [ ... ] }
```

**Redis pub/sub relay**: Telemetry ingester publishes to `leaderboard-updates` channel → Leaderboard API subscribes and fans out to all connected WebSocket clients. Decouples services without direct coupling.

---

## 4. Data Layer

### 4.1 TimescaleDB Schema

| Table | Type | Purpose |
|---|---|---|
| `contestants` | Regular | User registry |
| `submissions` | Regular | Upload + container metadata |
| `benchmark_runs` | Regular | Run lifecycle + final score |
| `order_events` | **Hypertable** | Raw telemetry (time-series) |
| `run_metrics_snapshots` | **Hypertable** | Aggregated 1s snapshots |
| `run_summary` | **Cont. Aggregate** | 5s bucketed stats for fast queries |
| `leaderboard` | **View** | Ranked live leaderboard |

### 4.2 Redis Key Schema

| Key | TTL | Value |
|---|---|---|
| `submission:{id}:status` | 1h | String status |
| `run:{id}:status` | run+5m | String status |
| `run:{id}:activeBots` | run+5m | Integer |
| `run:{id}:metrics` | 10m | JSON snapshot |
| `active-ports` | ∞ | Set of occupied ports |
| `leaderboard:snapshot` | 5s | JSON array |

### 4.3 Kafka Topics

| Topic | Partitions | Retention | Producers | Consumers |
|---|---|---|---|---|
| `telemetry-events` | 8 | 24h | Bot Fleet | Telemetry Ingester |
| `run-events` | 4 | 24h | Bot Fleet | Telemetry Ingester |
| `submission-events` | 4 | 24h | Submission Engine | Leaderboard API |

8 partitions on `telemetry-events` allows 8 parallel consumer instances for horizontal scaling.

---

## 5. Infrastructure as Code

### 5.1 Docker Compose (Local / CI)
- Single-command startup via `./scripts/bootstrap.sh`
- All services networked on `platform-net` bridge (172.20.0.0/16)
- Named volumes for data persistence across restarts
- Health checks on every service

### 5.2 Kubernetes (Production)
- Namespace: `iicpc`
- ConfigMap + Secrets for configuration
- StatefulSet for TimescaleDB (stable hostname + persistent volume)
- Deployments for all stateless services
- HPA on Bot Fleet (scale 2→10 replicas at 70% CPU)
- Ingress with WebSocket upgrade headers
- PVCs: Kafka (10Gi), TimescaleDB (20Gi), Submissions (50Gi, RWX)

### 5.3 Scaling Strategy

| Service | Scale-out mechanism |
|---|---|
| Bot Fleet | HPA (CPU-based); each replica adds 500 bot capacity |
| Telemetry Ingester | Add replicas → Kafka consumer group auto-rebalances |
| Submission Engine | Add replicas → shared RWX PVC for submission storage |
| Leaderboard API | Add replicas → stateless, Redis-backed session |
| Kafka | Add brokers + increase partition count |
| TimescaleDB | Read replicas for analytics; primary for writes |

---

## 6. API Surface

| Method | Path | Auth | Description |
|---|---|---|---|
| POST | `/api/auth/register` | — | Register contestant, get JWT |
| POST | `/api/submit` | JWT | Upload code, trigger sandboxing |
| GET  | `/api/submission/:id` | JWT | Poll sandbox build/run status |
| POST | `/api/run` | JWT | Launch benchmark run |
| GET  | `/api/run/:id` | — | Get run details + final score |
| GET  | `/api/leaderboard` | — | Top 100 ranked contestants |
| GET  | `/api/metrics/:id/live` | — | Latest metrics snapshot |
| GET  | `/api/metrics/:id/history` | — | Full time-series for charts |
| WS   | `/ws` | — | Live metric streaming |

---

## 7. Technology Choices & Rationale

| Technology | Choice | Rationale |
|---|---|---|
| Runtime | Node.js 20 | Non-blocking I/O ideal for high-concurrency bot coordination; `worker_threads` for CPU-bound bot loops |
| Message Bus | Kafka (Confluent) | Durable, ordered, partitioned — handles 500+ events/sec from bot fleet with zero loss |
| Time-series DB | TimescaleDB | PostgreSQL-compatible hypertables with continuous aggregates; perfect for sub-second metric snapshots |
| Cache / Pub-Sub | Redis | Sub-ms latency for hot data; pub/sub for WebSocket fan-out without tight coupling |
| Sandbox | Docker | Industry-standard container isolation; `CapDrop ALL` + resource limits enforce strict fairness |
| Orchestration | Kubernetes | HPA auto-scales bot fleet replicas under load; StatefulSets for persistent DB |
| Proxy | Nginx | WebSocket upgrade support; handles large uploads; TLS termination |
| Frontend | Vanilla JS + Chart.js | Zero build-time dependency; fast loading; WebSocket-native |

---

## 8. Operational Runbook

```bash
# Start everything (first time)
./scripts/bootstrap.sh

# Start with clean state
./scripts/bootstrap.sh --reset

# Run smoke tests
./scripts/smoke-test.sh

# Tail all service logs
docker compose logs -f

# Tail a specific service
docker compose logs -f bot-fleet

# Scale bot fleet replicas (Docker Compose)
docker compose up -d --scale bot-fleet=3

# Deploy to Kubernetes
kubectl apply -f k8s/manifests.yaml -n iicpc
kubectl rollout status deployment/leaderboard-api -n iicpc

# Check TimescaleDB hypertable chunk stats
docker exec iicpc-timescaledb psql -U iicpc -d benchmarks \
  -c "SELECT * FROM timescaledb_information.chunks LIMIT 20;"

# Monitor Kafka consumer lag
docker exec iicpc-kafka kafka-consumer-groups \
  --bootstrap-server localhost:9092 \
  --describe --group telemetry-ingester-group
```

---

## 9. Security Considerations

1. **Sandbox escape prevention**: Containers run with `--security-opt no-new-privileges`, drop all Linux capabilities, and bind to an isolated Docker network. The Docker socket is accessible only to the Submission Engine pod via a dedicated ServiceAccount.

2. **Resource fairness**: CPU pinning via `NanoCpus`, hard memory limits (no swap), and PID limits prevent any single submission from starving others.

3. **Build isolation**: Images are built with `networkmode: none` — submissions cannot exfiltrate data or download malicious dependencies during build.

4. **JWT expiry**: Tokens expire in 7 days; secrets are stored in Kubernetes Secrets, not ConfigMaps.

5. **Input validation**: File size capped at 50MB; allowed extensions whitelisted; filenames sanitized.
