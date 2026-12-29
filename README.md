<<<<<<< HEAD
# IICPC Summer Hackathon 2026 Solution
=======
# IICPC Summer Hackathon 2026
>>>>>>> bedc2cc (extracted files)
## Distributed Benchmarking & Hosting Platform

A production-grade platform that **containerizes contestant-submitted trading engines**, **stress-tests them with a distributed bot fleet**, and **streams live benchmark results** to a real-time leaderboard.

---

## Quickstart (Docker)

```bash
# Clone / unzip the project, then:
chmod +x scripts/*.sh
./scripts/bootstrap.sh

# Platform is live at:
#   Dashboard:  http://localhost
#   API:        http://localhost:3000/api
#   WebSocket:  ws://localhost/ws
```

**Reset to clean state:**
```bash
./scripts/bootstrap.sh --reset
```

**Run smoke tests:**
```bash
./scripts/smoke-test.sh
```

---

## Architecture Overview

```
Upload Code → Sandbox (Docker) → Launch Bot Fleet → Telemetry → Leaderboard
```

| Service | Port | Description |
|---|---|---|
| Leaderboard API | 3000 | REST API + WebSocket gateway + frontend |
| Submission Engine | 3001 | Code upload, Docker sandbox, container lifecycle |
| Bot Fleet | 3002 | Distributed trading bot orchestrator |
| Telemetry Ingester | 3003 | Kafka consumer, p99 stats, fill validation |
| TimescaleDB | 5432 | Time-series metrics storage |
| Kafka | 29092 | Event bus for telemetry pipeline |
| Redis | 6379 | Hot cache + WebSocket pub/sub relay |
| Nginx | 80 | Reverse proxy + static frontend |

Full design: see [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md)

---

## Contestant Flow

1. **Register** → `POST /api/auth/register` → receive JWT
2. **Upload** exchange code (C++/Rust/Go/Python) → `POST /api/submit`
3. Platform builds a Docker image and starts sandbox
4. **Trigger benchmark** → `POST /api/run` with bot count + duration
5. Bot fleet ramps up, hammers the sandbox endpoint
6. Watch **live metrics** stream on the dashboard
7. **Score** = composite of TPS (300pts) + Latency (300pts) + Correctness (250pts) + Stability (150pts)

---

## Exchange API Contract

Your submission must expose these endpoints on port **8080**:

| Method | Path | Description |
|---|---|---|
| `POST` | `/orders` | Place a LIMIT or MARKET order |
| `DELETE` | `/orders/:id` | Cancel an order |
| `GET` | `/orderbook` | Return current order book state |
| `GET` | `/health` | Health check (return `{"status":"ok"}`) |

**Order schema** (POST /orders body):
```json
{
  "orderId":  "uuid",
  "type":     "LIMIT | MARKET",
  "side":     "BUY | SELL",
  "price":    100.50,
  "quantity": 100
}
```

**Expected response**:
```json
{
  "orderId":        "uuid",
  "status":         "OPEN | PARTIAL | FILLED",
  "filledQuantity": 50,
  "fillPrice":      100.48
}
```

See [scripts/reference-exchange/main.py](scripts/reference-exchange/main.py) for a correct reference implementation.

---

## Scoring Formula

```
Total Score (0–1000) =
  TPS Score     (300): log₁₀(tps) / log₁₀(10000) × 300
  Latency Score (300): degrades from 300 at p99<100µs → 0 at p99>10s
  Correctness   (250): fill_accuracy × 250
  Stability     (150): (1 - error_rate) × 150
```

**To maximize your score**: optimize for throughput, minimize p99 latency, ensure correct price-time priority, and return proper HTTP status codes.

---

## Project Structure

```
iicpc-platform/
├── docker-compose.yml              # Full local stack
├── services/
│   ├── submission-engine/          # Code upload + Docker sandboxing
│   ├── bot-fleet/                  # Distributed trading bots
│   ├── telemetry-ingester/         # Kafka consumer + stats + scoring
│   └── leaderboard-api/            # REST API + WebSocket hub
├── frontend/
│   └── index.html                  # Live dashboard (served by API)
├── docker/
│   ├── init-timescale.sql          # DB schema + hypertables
│   └── nginx.conf                  # Reverse proxy config
├── k8s/
│   └── manifests.yaml              # Full Kubernetes deployment
├── scripts/
│   ├── bootstrap.sh                # One-command startup
│   ├── smoke-test.sh               # Integration test suite
│   └── reference-exchange/
│       └── main.py                 # Reference exchange implementation
└── docs/
    └── ARCHITECTURE.md             # Full system design document
```

---

## Tech Stack

- **Node.js 20** — all microservices
- **Kafka** (Confluent) — telemetry event bus (8-partition `telemetry-events` topic)
- **TimescaleDB** — PostgreSQL hypertables for sub-second metric time-series
- **Redis** — hot cache + pub/sub for WebSocket fan-out
- **Docker** — contestant sandbox isolation (CapDrop ALL, CPU/RAM limits)
- **Kubernetes** — production orchestration with HPA on bot fleet
- **Nginx** — reverse proxy, WebSocket upgrade, large file uploads
- **Chart.js** — live metric charts on the frontend
