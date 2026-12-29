/**
 * IICPC Leaderboard API & WebSocket Gateway
 *
 * Central orchestrator for the platform:
 *  - REST API for contestants (register, submit, trigger runs)
 *  - WebSocket server for live metric streaming to frontend
 *  - Subscribes to Redis pub/sub and fans out to all WS clients
 *  - Serves the compiled frontend (production)
 */

const express = require("express");
const http = require("http");
const WebSocket = require("ws");
const { Kafka } = require("kafkajs");
const redis = require("redis");
const { Pool } = require("pg");
const crypto = require("crypto");
const jwt = require("jsonwebtoken");
const path = require("path");

const app = express();
app.use(express.json());

const server = http.createServer(app);
const wss = new WebSocket.Server({ server, path: "/ws" });

// ── Clients ────────────────────────────────────────────────────────
const kafka = new Kafka({
  clientId: "leaderboard-api",
  brokers: (process.env.KAFKA_BROKERS || "kafka:9092").split(","),
});
const producer = kafka.producer();

const redisClient = redis.createClient({ url: process.env.REDIS_URL });
const redisSub = redisClient.duplicate();
const db = new Pool({ connectionString: process.env.DATABASE_URL });

const JWT_SECRET = process.env.JWT_SECRET || "iicpc_dev_secret";
const SUB_ENGINE = process.env.SUBMISSION_ENGINE_URL || "http://submission-engine:3001";
const BOT_FLEET = process.env.BOT_FLEET_URL || "http://bot-fleet:3002";

// ── WebSocket client registry ──────────────────────────────────────
// Map<runId|'leaderboard', Set<WebSocket>>
const subscribers = new Map();

function broadcast(channel, data) {
  const subs = subscribers.get(channel);
  if (!subs) return;
  const msg = JSON.stringify(data);
  for (const ws of subs) {
    if (ws.readyState === WebSocket.OPEN) ws.send(msg);
  }
}

wss.on("connection", (ws, req) => {
  ws.isAlive = true;
  ws.on("pong", () => (ws.isAlive = true));

  ws.on("message", (raw) => {
    try {
      const msg = JSON.parse(raw.toString());

      // Subscribe to a run channel or global leaderboard
      if (msg.type === "subscribe") {
        const channel = msg.runId || "leaderboard";
        if (!subscribers.has(channel)) subscribers.set(channel, new Set());
        subscribers.get(channel).add(ws);
        ws.channel = channel;
        ws.send(JSON.stringify({ type: "subscribed", channel }));
      }
    } catch (_) {}
  });

  ws.on("close", () => {
    if (ws.channel) subscribers.get(ws.channel)?.delete(ws);
  });
});

// Heartbeat
setInterval(() => {
  wss.clients.forEach((ws) => {
    if (!ws.isAlive) return ws.terminate();
    ws.isAlive = false;
    ws.ping();
  });
}, 30000);

// ── Redis pub/sub → WebSocket fan-out ─────────────────────────────
async function startPubSubRelay() {
  await redisSub.subscribe("leaderboard-updates", (message) => {
    try {
      const data = JSON.parse(message);
      const { runId, type } = data;

      // Fan out to run-specific subscribers
      if (runId) broadcast(runId, data);

      // Fan out leaderboard updates to global channel
      if (type === "run_complete" || type === "leaderboard_refresh") {
        broadcast("leaderboard", data);
      }
    } catch (_) {}
  });
}

// ── Auth middleware ────────────────────────────────────────────────
function auth(req, res, next) {
  const token = req.headers.authorization?.replace("Bearer ", "");
  if (!token) return res.status(401).json({ error: "Unauthorized" });
  try {
    req.user = jwt.verify(token, JWT_SECRET);
    next();
  } catch (_) {
    res.status(401).json({ error: "Invalid token" });
  }
}

// ── Routes ────────────────────────────────────────────────────────

// POST /api/auth/register
app.post("/api/auth/register", async (req, res) => {
  const { username, email, teamName } = req.body;
  if (!username || !email) return res.status(400).json({ error: "username and email required" });

  try {
    const { rows } = await db.query(
      `INSERT INTO contestants (username, email, team_name)
       VALUES ($1, $2, $3)
       ON CONFLICT (username) DO UPDATE SET email = EXCLUDED.email
       RETURNING id, username, team_name`,
      [username.trim(), email.trim().toLowerCase(), teamName || null]
    );
    const contestant = rows[0];
    const token = jwt.sign({ contestantId: contestant.id, username: contestant.username }, JWT_SECRET, {
      expiresIn: "7d",
    });
    res.json({ token, contestant });
  } catch (err) {
    if (err.code === "23505") return res.status(409).json({ error: "Username or email already taken" });
    res.status(500).json({ error: err.message });
  }
});

// POST /api/submit - proxy to submission-engine (multipart)
app.post("/api/submit", auth, async (req, res) => {
  // We pass through via redirect to submission-engine
  // The client sends multipart directly; we just proxy with added contestantId header
  res.redirect(307, `${SUB_ENGINE}/api/submit`);
});

// GET /api/submission/:id
app.get("/api/submission/:id", auth, async (req, res) => {
  const r = await fetch(`${SUB_ENGINE}/api/submission/${req.params.id}`);
  const data = await r.json();
  res.status(r.status).json(data);
});

// POST /api/run - Start a benchmark run
app.post("/api/run", auth, async (req, res) => {
  const { submissionId, botCount = 100, durationSecs = 60, protocol = "http" } = req.body;
  const contestantId = req.user.contestantId;

  if (!submissionId) return res.status(400).json({ error: "submissionId required" });

  // Validate submission belongs to contestant and is running
  const { rows } = await db.query(
    `SELECT id, container_port, status FROM submissions WHERE id = $1 AND contestant_id = $2`,
    [submissionId, contestantId]
  );
  if (!rows[0]) return res.status(404).json({ error: "Submission not found" });
  if (rows[0].status !== "running") {
    return res.status(400).json({ error: `Submission is ${rows[0].status}, must be running` });
  }

  const port = rows[0].container_port;
  const runId = crypto.randomUUID();

  // Create benchmark_run record
  await db.query(
    `INSERT INTO benchmark_runs (id, submission_id, contestant_id, status, bot_count, duration_secs)
     VALUES ($1, $2, $3, 'queued', $4, $5)`,
    [runId, submissionId, contestantId, botCount, durationSecs]
  );

  // Tell bot fleet to launch
  const targetUrl = `http://submission-engine-sandbox:${port}`; // internal docker network
  const fleetRes = await fetch(`${BOT_FLEET}/api/run/start`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ runId, targetUrl, botCount, durationSecs, protocol }),
  });

  if (!fleetRes.ok) {
    const err = await fleetRes.json();
    await db.query(`UPDATE benchmark_runs SET status = 'failed' WHERE id = $1`, [runId]);
    return res.status(500).json({ error: err.error });
  }

  await db.query(`UPDATE benchmark_runs SET status = 'running' WHERE id = $1`, [runId]);

  res.status(202).json({ runId, status: "running", botCount, durationSecs });
});

// GET /api/run/:id
app.get("/api/run/:id", async (req, res) => {
  const { rows } = await db.query(
    `SELECT br.*, c.username, c.team_name
     FROM benchmark_runs br
     JOIN contestants c ON c.id = br.contestant_id
     WHERE br.id = $1`,
    [req.params.id]
  );
  if (!rows[0]) return res.status(404).json({ error: "Not found" });
  res.json(rows[0]);
});

// GET /api/leaderboard - Full leaderboard
app.get("/api/leaderboard", async (req, res) => {
  const cached = await redisClient.get("leaderboard:snapshot");
  if (cached) return res.json(JSON.parse(cached));

  const { rows } = await db.query(
    `SELECT
       contestant_id,
       username,
       team_name,
       run_id,
       composite_score,
       status,
       language,
       started_at,
       ended_at,
       rank
     FROM leaderboard
     LIMIT 100`
  );

  await redisClient.set("leaderboard:snapshot", JSON.stringify(rows), { EX: 5 });
  res.json(rows);
});

// GET /api/leaderboard/live - SSE stream for polling clients
app.get("/api/leaderboard/live", (req, res) => {
  res.setHeader("Content-Type", "text/event-stream");
  res.setHeader("Cache-Control", "no-cache");
  res.setHeader("Connection", "keep-alive");

  const send = (data) => res.write(`data: ${JSON.stringify(data)}\n\n`);

  // Send initial snapshot
  db.query(`SELECT * FROM leaderboard LIMIT 100`).then(({ rows }) => send({ type: "snapshot", rows }));

  const interval = setInterval(async () => {
    const { rows } = await db.query(`SELECT * FROM leaderboard LIMIT 100`);
    send({ type: "refresh", rows });
  }, 3000);

  req.on("close", () => clearInterval(interval));
});

// GET /api/metrics/:runId/live
app.get("/api/metrics/:runId/live", async (req, res) => {
  const cached = await redisClient.get(`run:${req.params.runId}:metrics`);
  if (cached) return res.json(JSON.parse(cached));
  res.status(404).json({ error: "No metrics yet" });
});

// GET /api/metrics/:runId/history
app.get("/api/metrics/:runId/history", async (req, res) => {
  const r = await fetch(
    `${process.env.TELEMETRY_URL || "http://telemetry-ingester:3003"}/api/telemetry/${req.params.runId}/history`
  );
  res.status(r.status).json(await r.json());
});

// Health check — must be BEFORE static/catch-all
app.get("/health", (_, res) =>
  res.json({ status: "ok", service: "leaderboard-api", wsClients: wss.clients.size })
);

// Serve frontend static files
app.use(express.static(path.join(__dirname, "public")));

// SPA fallback — serve index.html for any non-API route
app.get("*", (req, res) => {
  if (req.path.startsWith("/api") || req.path === "/ws") {
    return res.status(404).json({ error: "Not found" });
  }
  const indexPath = path.join(__dirname, "public", "index.html");
  res.sendFile(indexPath, (err) => {
    if (err) {
      // If no public/index.html, send an inline fallback
      res.status(200).send(`<!DOCTYPE html>
<html><head><meta charset="UTF-8"/>
<title>IICPC Platform</title>
<meta http-equiv="refresh" content="0;url=http://localhost:3000"/>
</head><body style="background:#060810;color:#00e5ff;font-family:monospace;padding:40px">
<h2>IICPC Exchange Benchmarking Platform</h2>
<p>API is running. Open <a href="http://localhost:3000/api/leaderboard" style="color:#00e5ff">leaderboard</a></p>
<p style="color:#4a5568">Note: Static frontend not mounted. Check frontend/dist volume.</p>
</body></html>`);
    }
  });
});

// ── Bootstrap ────────────────────────────────────────────────────
async function main() {
  await redisClient.connect();
  await redisSub.connect();
  await producer.connect();

  await startPubSubRelay();

  server.listen(process.env.PORT || 3000, () => {
    console.log("[leaderboard-api] Ready on port", process.env.PORT || 3000);
  });

  // Periodically refresh leaderboard cache
  setInterval(async () => {
    try {
      const { rows } = await db.query(`SELECT * FROM leaderboard LIMIT 100`);
      await redisClient.set("leaderboard:snapshot", JSON.stringify(rows), { EX: 5 });
      broadcast("leaderboard", { type: "leaderboard_refresh", rows });
    } catch (_) {}
  }, 3000);
}

main().catch((err) => {
  console.error("[leaderboard-api] Fatal:", err);
  process.exit(1);
});
