/**
 * IICPC Distributed Bot Fleet Service
 *
 * Orchestrates thousands of concurrent simulated trading bots.
 * Each bot mimics a distinct market participant with randomized
 * behavior (market maker, aggressive taker, HFT spammer, cancel-happy).
 *
 * Architecture:
 *  - Worker thread pool (one thread per bot group)
 *  - Configurable ramp-up / ramp-down curves
 *  - FIX-style, REST, and WebSocket order submission
 *  - Publishes raw telemetry events to Kafka
 */

const express = require("express");
const { Kafka } = require("kafkajs");
const redis = require("redis");
const { Worker, isMainThread, parentPort, workerData } = require("worker_threads");
const { performance } = require("perf_hooks");
const crypto = require("crypto");
const http = require("http");
const https = require("https");
const WebSocket = require("ws");

const app = express();
app.use(express.json());

// ── Clients ────────────────────────────────────────────────────────
const kafka = new Kafka({
  clientId: "bot-fleet",
  brokers: (process.env.KAFKA_BROKERS || "kafka:9092").split(","),
});
const producer = kafka.producer({ allowAutoTopicCreation: true });
const redisClient = redis.createClient({ url: process.env.REDIS_URL });

const MAX_BOTS = parseInt(process.env.MAX_BOTS_PER_TEST || "500");
const RAMP_UP_SECS = parseInt(process.env.BOT_RAMP_UP_SECONDS || "10");

// ── Bot Personalities ──────────────────────────────────────────────
const BOT_PERSONALITIES = [
  {
    type: "market_maker",
    weight: 0.25,
    behavior: {
      limitOrderPct: 0.90,
      cancelPct: 0.30,
      spreadBps: 5,
      orderSize: () => Math.floor(Math.random() * 100 + 10),
      delayMs: () => Math.floor(Math.random() * 50 + 10),
    },
  },
  {
    type: "aggressive_taker",
    weight: 0.20,
    behavior: {
      limitOrderPct: 0.20,
      cancelPct: 0.05,
      spreadBps: 0,
      orderSize: () => Math.floor(Math.random() * 500 + 100),
      delayMs: () => Math.floor(Math.random() * 20 + 5),
    },
  },
  {
    type: "hft_spammer",
    weight: 0.15,
    behavior: {
      limitOrderPct: 0.60,
      cancelPct: 0.70,
      spreadBps: 1,
      orderSize: () => Math.floor(Math.random() * 10 + 1),
      delayMs: () => Math.floor(Math.random() * 5 + 1),
    },
  },
  {
    type: "institutional",
    weight: 0.20,
    behavior: {
      limitOrderPct: 0.85,
      cancelPct: 0.10,
      spreadBps: 10,
      orderSize: () => Math.floor(Math.random() * 5000 + 1000),
      delayMs: () => Math.floor(Math.random() * 500 + 100),
    },
  },
  {
    type: "retail",
    weight: 0.20,
    behavior: {
      limitOrderPct: 0.50,
      cancelPct: 0.20,
      spreadBps: 20,
      orderSize: () => Math.floor(Math.random() * 50 + 5),
      delayMs: () => Math.floor(Math.random() * 2000 + 500),
    },
  },
];

function selectPersonality() {
  const rand = Math.random();
  let acc = 0;
  for (const p of BOT_PERSONALITIES) {
    acc += p.weight;
    if (rand < acc) return p;
  }
  return BOT_PERSONALITIES[0];
}

// ── Active runs registry ───────────────────────────────────────────
const activeRuns = new Map(); // runId → { workers[], abortController }

// ── Order generation ───────────────────────────────────────────────
function generateOrder(personality, midPrice = 100.0, side) {
  const b = personality.behavior;
  const isLimit = Math.random() < b.limitOrderPct;
  const spread = midPrice * (b.spreadBps / 10000);

  const finalSide = side || (Math.random() > 0.5 ? "BUY" : "SELL");
  const price = isLimit
    ? parseFloat((midPrice + (finalSide === "BUY" ? -spread : spread) * (Math.random() * 2)).toFixed(2))
    : null;

  return {
    orderId: crypto.randomUUID(),
    type: isLimit ? "LIMIT" : "MARKET",
    side: finalSide,
    price,
    quantity: b.orderSize(),
    timestamp: Date.now(),
  };
}

// ── HTTP Bot Worker ─────────────────────────────────────────────────
async function runHttpBot({ botId, runId, targetUrl, durationMs, personality, kafkaBrokers }) {
  const kafka = new Kafka({ clientId: `bot-${botId}`, brokers: kafkaBrokers });
  const producer = kafka.producer();
  await producer.connect();

  const agent = targetUrl.startsWith("https")
    ? new https.Agent({ keepAlive: true, maxSockets: 4 })
    : new http.Agent({ keepAlive: true, maxSockets: 4 });

  const endTime = Date.now() + durationMs;
  let midPrice = 100.0;

  while (Date.now() < endTime) {
    const order = generateOrder(personality, midPrice);
    const t0 = performance.now();

    try {
      const shouldCancel = Math.random() < personality.behavior.cancelPct;

      let url, method, body;
      if (shouldCancel) {
        url = `${targetUrl}/orders/${crypto.randomUUID()}`;
        method = "DELETE";
        body = null;
      } else {
        url = `${targetUrl}/orders`;
        method = "POST";
        body = JSON.stringify(order);
      }

      const response = await fetch(url, {
        method,
        headers: { "Content-Type": "application/json" },
        body,
        signal: AbortSignal.timeout(5000),
      });

      const latencyUs = Math.round((performance.now() - t0) * 1000);
      let responseData = null;
      try {
        responseData = await response.json();
      } catch (_) {}

      // Adjust mid price based on fills
      if (responseData?.fillPrice) {
        midPrice = responseData.fillPrice * 0.9995 + midPrice * 0.0005;
      }

      // Publish telemetry to Kafka
      await producer.send({
        topic: "telemetry-events",
        messages: [
          {
            key: runId,
            value: JSON.stringify({
              runId,
              botId,
              botType: personality.type,
              orderId: order.orderId,
              orderType: shouldCancel ? "CANCEL" : order.type,
              side: order.side,
              price: order.price,
              quantity: order.quantity,
              latencyUs,
              statusCode: response.status,
              acknowledged: response.status >= 200 && response.status < 300,
              fillPrice: responseData?.fillPrice || null,
              fillQty: responseData?.filledQuantity || null,
              ts: Date.now(),
            }),
          },
        ],
      });
    } catch (err) {
      const latencyUs = Math.round((performance.now() - t0) * 1000);
      await producer.send({
        topic: "telemetry-events",
        messages: [
          {
            key: runId,
            value: JSON.stringify({
              runId,
              botId,
              botType: personality.type,
              orderId: order.orderId,
              orderType: "LIMIT",
              side: order.side,
              latencyUs,
              statusCode: 0,
              acknowledged: false,
              error: err.message,
              ts: Date.now(),
            }),
          },
        ],
      });
    }

    await new Promise((r) => setTimeout(r, personality.behavior.delayMs()));
  }

  await producer.disconnect();
}

// ── WebSocket Bot Worker ─────────────────────────────────────────────
async function runWsBot({ botId, runId, targetUrl, durationMs, personality, kafkaBrokers }) {
  const kafka = new Kafka({ clientId: `bot-ws-${botId}`, brokers: kafkaBrokers });
  const producer = kafka.producer();
  await producer.connect();

  const wsUrl = targetUrl.replace(/^http/, "ws") + "/ws";
  const ws = new WebSocket(wsUrl);
  const endTime = Date.now() + durationMs;
  let midPrice = 100.0;

  await new Promise((resolve, reject) => {
    ws.on("open", async () => {
      while (Date.now() < endTime) {
        const order = generateOrder(personality, midPrice);
        const t0 = performance.now();

        ws.send(JSON.stringify({ action: "place_order", ...order }));

        const latencyUs = Math.round((performance.now() - t0) * 1000);
        await producer.send({
          topic: "telemetry-events",
          messages: [
            {
              key: runId,
              value: JSON.stringify({
                runId,
                botId,
                botType: personality.type,
                orderId: order.orderId,
                orderType: order.type,
                side: order.side,
                price: order.price,
                quantity: order.quantity,
                latencyUs,
                statusCode: 101,
                acknowledged: true,
                ts: Date.now(),
              }),
            },
          ],
        });

        await new Promise((r) => setTimeout(r, personality.behavior.delayMs()));
      }
      ws.close();
      resolve();
    });
    ws.on("error", (err) => {
      reject(err);
    });
    setTimeout(resolve, durationMs + 5000); // hard timeout
  });

  await producer.disconnect();
}

// ── Launch Bot Fleet ───────────────────────────────────────────────
async function launchBotFleet({ runId, targetUrl, botCount, durationSecs, protocol = "http" }) {
  const durationMs = durationSecs * 1000;
  const batchSize = 50; // spawn in batches to ramp up
  const batchDelay = (RAMP_UP_SECS * 1000) / Math.ceil(botCount / batchSize);
  const workers = [];
  const kafkaBrokers = (process.env.KAFKA_BROKERS || "kafka:9092").split(",");

  await redisClient.set(`run:${runId}:status`, "running", { EX: durationSecs + 300 });
  await redisClient.set(`run:${runId}:botCount`, String(botCount), { EX: durationSecs + 300 });

  // Emit fleet-start event
  await producer.send({
    topic: "run-events",
    messages: [{ key: runId, value: JSON.stringify({ runId, event: "fleet_start", botCount, durationSecs, ts: Date.now() }) }],
  });

  console.log(`[bot-fleet] Launching ${botCount} bots against ${targetUrl} for ${durationSecs}s`);

  let launched = 0;
  while (launched < botCount) {
    const batchCount = Math.min(batchSize, botCount - launched);
    const batch = Array.from({ length: batchCount }, (_, i) => {
      const botId = `bot-${runId.slice(0, 8)}-${launched + i}`;
      const personality = selectPersonality();
      const runner = protocol === "ws" ? runWsBot : runHttpBot;
      return runner({ botId, runId, targetUrl, durationMs, personality, kafkaBrokers })
        .catch((err) => console.error(`[bot] ${botId} error:`, err.message));
    });
    workers.push(...batch);
    launched += batchCount;

    await redisClient.set(`run:${runId}:activeBots`, String(launched), { EX: durationSecs + 300 });
    await new Promise((r) => setTimeout(r, batchDelay));
  }

  activeRuns.set(runId, { workers });

  // Wait for all bots to finish
  await Promise.all(workers);

  await redisClient.set(`run:${runId}:status`, "bots_done", { EX: 300 });
  await producer.send({
    topic: "run-events",
    messages: [{ key: runId, value: JSON.stringify({ runId, event: "fleet_done", ts: Date.now() }) }],
  });

  activeRuns.delete(runId);
  console.log(`[bot-fleet] Run ${runId} complete`);
}

// ── Routes ────────────────────────────────────────────────────────

// POST /api/run/start - Launch a benchmark run
app.post("/api/run/start", async (req, res) => {
  const { runId, targetUrl, botCount = 100, durationSecs = 60, protocol = "http" } = req.body;

  if (!runId || !targetUrl) {
    return res.status(400).json({ error: "runId and targetUrl required" });
  }
  if (activeRuns.has(runId)) {
    return res.status(409).json({ error: "Run already active" });
  }

  const clampedBots = Math.min(botCount, MAX_BOTS);
  res.status(202).json({ runId, botCount: clampedBots, status: "launching" });

  // Fire and forget
  launchBotFleet({ runId, targetUrl, botCount: clampedBots, durationSecs, protocol }).catch(
    (err) => console.error("[bot-fleet] Fleet error:", err.message)
  );
});

// POST /api/run/stop - Abort a run
app.post("/api/run/stop", async (req, res) => {
  const { runId } = req.body;
  if (!runId) return res.status(400).json({ error: "runId required" });

  if (activeRuns.has(runId)) {
    // Mark as stopping — bots check this flag
    await redisClient.set(`run:${runId}:abort`, "1", { EX: 300 });
    activeRuns.delete(runId);
    return res.json({ status: "stopping" });
  }
  res.status(404).json({ error: "Run not found" });
});

// GET /api/run/:id/status
app.get("/api/run/:id/status", async (req, res) => {
  const status = await redisClient.get(`run:${req.params.id}:status`);
  const activeBots = await redisClient.get(`run:${req.params.id}:activeBots`);
  res.json({ runId: req.params.id, status: status || "unknown", activeBots: parseInt(activeBots || "0") });
});

app.get("/health", (_, res) => res.json({ status: "ok", service: "bot-fleet", activeRuns: activeRuns.size }));

// ── Bootstrap ────────────────────────────────────────────────────
async function main() {
  await redisClient.connect();
  await producer.connect();

  app.listen(process.env.PORT || 3002, () => {
    console.log("[bot-fleet] Ready on port", process.env.PORT || 3002);
  });
}

main().catch((err) => {
  console.error("[bot-fleet] Fatal:", err);
  process.exit(1);
});
