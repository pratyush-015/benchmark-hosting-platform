/**
 * IICPC Telemetry & Validation Ingester
 *
 * Consumes raw order events from Kafka, computes:
 *  - Rolling p50 / p90 / p99 latency using a t-digest approximation
 *  - Throughput (TPS) per 1-second window
 *  - Fill correctness (price-time priority validation)
 *  - Composite benchmark score
 *
 * Writes aggregated snapshots to TimescaleDB hypertable.
 * Publishes live metric updates to Redis pub/sub for WebSocket delivery.
 */

const express = require("express");
const { Kafka } = require("kafkajs");
const redis = require("redis");
const { Pool } = require("pg");

const app = express();
app.use(express.json());

// ── Clients ────────────────────────────────────────────────────────
const kafka = new Kafka({
  clientId: "telemetry-ingester",
  brokers: (process.env.KAFKA_BROKERS || "kafka:9092").split(","),
  retry: { retries: 8, initialRetryTime: 300 },
});

const consumer = kafka.consumer({ groupId: "telemetry-ingester-group" });
const runsConsumer = kafka.consumer({ groupId: "run-events-group" });
const producer = kafka.producer();

const redisClient = redis.createClient({ url: process.env.REDIS_URL });
const redisPub = redisClient.duplicate();
const db = new Pool({ connectionString: process.env.DATABASE_URL });

// ── In-memory per-run state ────────────────────────────────────────
class RunState {
  constructor(runId) {
    this.runId = runId;
    this.startTime = Date.now();
    this.windowStart = Date.now();

    // Rolling latency buffer (last 10k samples for percentile calc)
    this.latencyBuffer = [];
    this.MAX_BUFFER = 10000;

    // Throughput counters
    this.windowOrders = 0;
    this.totalOrders = 0;
    this.totalErrors = 0;

    // Fill validation
    this.totalFills = 0;
    this.correctFills = 0;

    // Order book state for price-time priority validation
    this.openOrders = new Map(); // orderId → {side, price, ts}
    this.lastFillPriceBuy = null;
    this.lastFillPriceSell = null;

    // Snapshot buffer for DB writes
    this.pendingSnapshots = [];
    this.FLUSH_INTERVAL_MS = 1000;
    this.lastFlush = Date.now();

    // Peak TPS tracker
    this.peakTps = 0;
  }

  recordEvent(event) {
    const { latencyUs, acknowledged, orderType, side, price, fillPrice, fillQty, orderId } = event;

    // Throughput
    this.totalOrders++;
    this.windowOrders++;
    if (!acknowledged) this.totalErrors++;

    // Track open orders for correctness validation
    if (orderType === "LIMIT" && acknowledged && price) {
      this.openOrders.set(orderId, { side, price, ts: event.ts });
    } else if (orderType === "CANCEL") {
      this.openOrders.delete(event.orderId);
    }

    // Latency buffer (circular)
    if (latencyUs > 0) {
      if (this.latencyBuffer.length >= this.MAX_BUFFER) {
        this.latencyBuffer.shift();
      }
      this.latencyBuffer.push(latencyUs);
    }

    // Fill correctness: validate price-time priority
    if (fillPrice && fillQty > 0) {
      this.totalFills++;
      const correct = this.validateFillCorrectness(side, fillPrice, price);
      if (correct) this.correctFills++;
    }
  }

  /**
   * Price-time priority: a BUY fill should be at or below the limit price,
   * a SELL fill at or above. Also check against last fill price for monotonicity.
   */
  validateFillCorrectness(side, fillPrice, limitPrice) {
    if (side === "BUY") {
      if (limitPrice && fillPrice > limitPrice) return false;
      if (this.lastFillPriceBuy !== null && fillPrice > this.lastFillPriceBuy * 1.001) return false;
      this.lastFillPriceBuy = fillPrice;
    } else if (side === "SELL") {
      if (limitPrice && fillPrice < limitPrice) return false;
      if (this.lastFillPriceSell !== null && fillPrice < this.lastFillPriceSell * 0.999) return false;
      this.lastFillPriceSell = fillPrice;
    }
    return true;
  }

  percentile(p) {
    if (this.latencyBuffer.length === 0) return 0;
    const sorted = [...this.latencyBuffer].sort((a, b) => a - b);
    const idx = Math.ceil((p / 100) * sorted.length) - 1;
    return sorted[Math.max(0, idx)];
  }

  getSnapshot() {
    const now = Date.now();
    const windowMs = now - this.windowStart;
    const tps = windowMs > 0 ? (this.windowOrders / windowMs) * 1000 : 0;

    if (tps > this.peakTps) this.peakTps = tps;

    const snapshot = {
      runId: this.runId,
      time: new Date().toISOString(),
      tps: parseFloat(tps.toFixed(2)),
      peakTps: parseFloat(this.peakTps.toFixed(2)),
      p50LatencyUs: this.percentile(50),
      p90LatencyUs: this.percentile(90),
      p99LatencyUs: this.percentile(99),
      errorRate: this.totalOrders > 0 ? this.totalErrors / this.totalOrders : 0,
      fillAccuracy: this.totalFills > 0 ? this.correctFills / this.totalFills : 1.0,
      totalOrders: this.totalOrders,
      activeBots: 0, // filled from Redis
    };

    // Reset window
    this.windowOrders = 0;
    this.windowStart = now;

    return snapshot;
  }

  computeCompositeScore(snapshot) {
    /**
     * Composite score formula (0–1000 pts):
     *
     *  TPS score      (300 pts): log-scaled, 10k TPS = full score
     *  Latency score  (300 pts): p99 < 100µs = full score, degrades to 0 at 10s
     *  Correctness    (250 pts): fill accuracy × 250
     *  Stability      (150 pts): (1 - error_rate) × 150
     */
    const tpsScore = Math.min(300, (Math.log10(Math.max(1, snapshot.tps)) / Math.log10(10000)) * 300);

    const p99ms = snapshot.p99LatencyUs / 1000;
    const latencyScore = Math.max(0, 300 * (1 - Math.log10(Math.max(0.1, p99ms)) / Math.log10(10000)));

    const correctnessScore = snapshot.fillAccuracy * 250;
    const stabilityScore = (1 - snapshot.errorRate) * 150;

    return parseFloat((tpsScore + latencyScore + correctnessScore + stabilityScore).toFixed(2));
  }
}

const runStates = new Map();

// ── Kafka Consumer: telemetry-events ─────────────────────────────
async function startTelemetryConsumer() {
  await consumer.subscribe({ topics: ["telemetry-events"], fromBeginning: false });

  await consumer.run({
    eachBatch: async ({ batch }) => {
      for (const message of batch.messages) {
        try {
          const event = JSON.parse(message.value.toString());
          const { runId } = event;
          if (!runId) continue;

          if (!runStates.has(runId)) {
            runStates.set(runId, new RunState(runId));
          }
          runStates.get(runId).recordEvent(event);
        } catch (err) {
          console.error("[telemetry] Parse error:", err.message);
        }
      }
    },
  });
}

// ── Kafka Consumer: run-events ────────────────────────────────────
async function startRunEventsConsumer() {
  await runsConsumer.subscribe({ topics: ["run-events"], fromBeginning: false });

  await runsConsumer.run({
    eachMessage: async ({ message }) => {
      const event = JSON.parse(message.value.toString());
      const { runId, event: evType } = event;

      if (evType === "fleet_start") {
        if (!runStates.has(runId)) runStates.set(runId, new RunState(runId));
        console.log(`[telemetry] Tracking run ${runId}`);
      }

      if (evType === "fleet_done") {
        console.log(`[telemetry] Fleet done for ${runId}, computing final score`);
        const state = runStates.get(runId);
        if (state) {
          const snap = state.getSnapshot();
          const score = state.computeCompositeScore(snap);

          await db.query(
            `UPDATE benchmark_runs
             SET status = 'completed', composite_score = $1, ended_at = NOW()
             WHERE id = $2`,
            [score, runId]
          );

          await redisPub.publish(
            "leaderboard-updates",
            JSON.stringify({ type: "run_complete", runId, score, snap })
          );

          console.log(`[telemetry] Run ${runId} final score: ${score}`);
          runStates.delete(runId);
        }
      }
    },
  });
}

// ── Periodic snapshot flusher ──────────────────────────────────────
async function flushSnapshots() {
  for (const [runId, state] of runStates.entries()) {
    if (state.totalOrders === 0) continue;

    const snap = state.getSnapshot();
    const activeBots = parseInt(
      (await redisClient.get(`run:${runId}:activeBots`)) || "0"
    );
    snap.activeBots = activeBots;

    const score = state.computeCompositeScore(snap);

    // Write to TimescaleDB
    try {
      await db.query(
        `INSERT INTO run_metrics_snapshots
           (time, run_id, tps, p50_latency_us, p90_latency_us, p99_latency_us, error_rate, active_bots, fill_accuracy)
         VALUES (NOW(), $1, $2, $3, $4, $5, $6, $7, $8)`,
        [
          runId,
          snap.tps,
          snap.p50LatencyUs,
          snap.p90LatencyUs,
          snap.p99LatencyUs,
          snap.errorRate,
          snap.activeBots,
          snap.fillAccuracy,
        ]
      );
    } catch (err) {
      console.error("[telemetry] DB write error:", err.message);
    }

    // Cache latest metrics in Redis
    await redisClient.set(
      `run:${runId}:metrics`,
      JSON.stringify({ ...snap, score }),
      { EX: 600 }
    );

    // Publish to WebSocket clients via Redis pub/sub
    await redisPub.publish(
      "leaderboard-updates",
      JSON.stringify({ type: "metrics_update", runId, score, snap })
    );
  }
}

// ── Routes ────────────────────────────────────────────────────────

// GET /api/telemetry/:runId/live - Latest metrics for a run
app.get("/api/telemetry/:runId/live", async (req, res) => {
  const cached = await redisClient.get(`run:${req.params.runId}:metrics`);
  if (cached) return res.json(JSON.parse(cached));

  // Fallback to DB
  const { rows } = await db.query(
    `SELECT * FROM run_metrics_snapshots
     WHERE run_id = $1
     ORDER BY time DESC LIMIT 1`,
    [req.params.runId]
  );
  if (!rows[0]) return res.status(404).json({ error: "No metrics yet" });
  res.json(rows[0]);
});

// GET /api/telemetry/:runId/history - Time-series for charts
app.get("/api/telemetry/:runId/history", async (req, res) => {
  const { rows } = await db.query(
    `SELECT
       time_bucket('1 second', time) AS bucket,
       AVG(tps) AS tps,
       AVG(p50_latency_us) AS p50,
       AVG(p90_latency_us) AS p90,
       AVG(p99_latency_us) AS p99,
       AVG(error_rate) AS error_rate,
       AVG(fill_accuracy) AS fill_accuracy
     FROM run_metrics_snapshots
     WHERE run_id = $1
     GROUP BY bucket
     ORDER BY bucket ASC`,
    [req.params.runId]
  );
  res.json(rows);
});

app.get("/health", (_, res) =>
  res.json({ status: "ok", service: "telemetry-ingester", activeRuns: runStates.size })
);

// ── Bootstrap ────────────────────────────────────────────────────
async function main() {
  await redisClient.connect();
  await redisPub.connect();
  await producer.connect();

  app.listen(process.env.PORT || 3003, () => {
    console.log("[telemetry-ingester] Ready on port", process.env.PORT || 3003);
  });

  await startTelemetryConsumer();
  await startRunEventsConsumer();

  // Flush snapshots every second
  setInterval(flushSnapshots, 1000);

  console.log("[telemetry-ingester] Consuming from Kafka...");
}

main().catch((err) => {
  console.error("[telemetry-ingester] Fatal:", err);
  process.exit(1);
});
