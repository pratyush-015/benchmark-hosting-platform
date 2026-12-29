/**
 * IICPC Submission & Sandboxing Engine
 *
 * Handles:
 *  - Secure file upload (multipart)
 *  - Language detection & build validation
 *  - Docker containerization with CPU/memory isolation
 *  - Lifecycle management (start, stop, cleanup)
 *  - Kafka events for status updates
 */

const express = require("express");
const multer = require("multer");
const Docker = require("dockerode");
const { Kafka } = require("kafkajs");
const redis = require("redis");
const { Pool } = require("pg");
const path = require("path");
const fs = require("fs/promises");
const crypto = require("crypto");
const { promisify } = require("util");
const { exec } = require("child_process");
const execAsync = promisify(exec);

const app = express();
app.use(express.json());

// ── Clients ────────────────────────────────────────────────────────
const docker = new Docker({ socketPath: "/var/run/docker.sock" });

const kafka = new Kafka({
  clientId: "submission-engine",
  brokers: (process.env.KAFKA_BROKERS || "kafka:9092").split(","),
  retry: { retries: 8, initialRetryTime: 300 },
});
const producer = kafka.producer();

const redisClient = redis.createClient({ url: process.env.REDIS_URL });
const db = new Pool({ connectionString: process.env.DATABASE_URL });

// ── Storage ────────────────────────────────────────────────────────
const STORAGE_PATH = process.env.STORAGE_PATH || "/submissions";
const MAX_SIZE = parseInt(process.env.MAX_SUBMISSION_SIZE_MB || "50") * 1024 * 1024;
const CPU_LIMIT = process.env.SANDBOX_CPU_LIMIT || "2.0";
const MEM_LIMIT = process.env.SANDBOX_MEMORY_LIMIT || "512m";

const storage = multer.diskStorage({
  destination: async (req, file, cb) => {
    const dir = path.join(STORAGE_PATH, req.submissionId);
    await fs.mkdir(dir, { recursive: true });
    cb(null, dir);
  },
  filename: (req, file, cb) => cb(null, file.originalname),
});

const upload = multer({
  storage,
  limits: { fileSize: MAX_SIZE },
  fileFilter: (req, file, cb) => {
    const allowed = [".cpp", ".c", ".rs", ".go", ".py", ".zip", ".tar.gz", ".tgz"];
    const ext = path.extname(file.originalname).toLowerCase();
    if (allowed.includes(ext)) cb(null, true);
    else cb(new Error(`File type ${ext} not allowed`));
  },
});

// ── Language → Docker Build Context ───────────────────────────────
const LANGUAGE_CONFIGS = {
  cpp: {
    detect: (files) => files.some((f) => f.endsWith(".cpp") || f.endsWith(".c")),
    baseImage: "gcc:13",
    buildCmd: "g++ -O2 -std=c++17 -o exchange *.cpp -lpthread",
    runCmd: "./exchange",
    port: 8080,
  },
  rust: {
    detect: (files) => files.some((f) => f === "Cargo.toml"),
    baseImage: "rust:1.77-slim",
    buildCmd: "cargo build --release && cp target/release/* /app/exchange",
    runCmd: "/app/exchange",
    port: 8080,
  },
  go: {
    detect: (files) => files.some((f) => f === "go.mod" || f.endsWith(".go")),
    baseImage: "golang:1.22-alpine",
    buildCmd: "go build -o exchange .",
    runCmd: "./exchange",
    port: 8080,
  },
  python: {
    detect: (files) => files.some((f) => f.endsWith(".py")),
    baseImage: "python:3.11-slim",
    buildCmd: "pip install -r requirements.txt 2>/dev/null || true",
    runCmd: "python main.py",
    port: 8080,
  },
};

// ── Dockerfile Generator ───────────────────────────────────────────
function generateDockerfile(lang, config) {
  return `FROM ${config.baseImage}
LABEL iicpc.sandbox="true"
WORKDIR /app
COPY . .

# Security: drop all capabilities, run as non-root
RUN useradd -r -u 1001 sandbox && \\
    chown -R sandbox:sandbox /app

# Build step
RUN ${config.buildCmd}

USER sandbox
EXPOSE ${config.port}

# Health check
HEALTHCHECK --interval=5s --timeout=3s --start-period=30s --retries=3 \\
    CMD curl -f http://localhost:${config.port}/health || exit 1

CMD ["${config.runCmd.split(" ")[0]}"${config.runCmd.split(" ").slice(1).map(a => `, "${a}"`).join("")}]
`;
}

// ── Emit Kafka event ──────────────────────────────────────────────
async function emitEvent(topic, payload) {
  await producer.send({
    topic,
    messages: [{ key: payload.submissionId, value: JSON.stringify(payload) }],
  });
}

// ── Update submission status ──────────────────────────────────────
async function updateStatus(submissionId, status, extra = {}) {
  await db.query(
    `UPDATE submissions SET status = $1, ${
      extra.containerId ? "container_id = $3, container_port = $4, " : ""
    }${extra.error ? "error_log = $3, " : ""}
    ${status === "completed" ? "completed_at = NOW(), " : ""}
    submitted_at = submitted_at WHERE id = $2`,
    extra.containerId
      ? [status, submissionId, extra.containerId, extra.port]
      : extra.error
      ? [status, submissionId, extra.error]
      : [status, submissionId]
  );
  await redisClient.set(`submission:${submissionId}:status`, status, { EX: 3600 });
  await emitEvent("submission-events", { submissionId, status, ...extra, ts: Date.now() });
}

// ── Find free port ──────────────────────────────────────────────
async function getFreePort(start = 20000, end = 30000) {
  const used = await redisClient.sMembers("active-ports");
  for (let p = start; p <= end; p++) {
    if (!used.includes(String(p))) {
      await redisClient.sAdd("active-ports", String(p));
      return p;
    }
  }
  throw new Error("No free ports available");
}

// ── Build & Launch Container ───────────────────────────────────────
async function buildAndLaunch(submissionId, submissionDir, langConfig) {
  const imageTag = `iicpc-sandbox-${submissionId}:latest`;

  await updateStatus(submissionId, "building");

  // Write Dockerfile
  const lang = Object.keys(LANGUAGE_CONFIGS).find((k) =>
    LANGUAGE_CONFIGS[k] === langConfig
  );
  const dockerfilePath = path.join(submissionDir, "Dockerfile");
  await fs.writeFile(dockerfilePath, generateDockerfile(lang, langConfig));

  // Build image
  const buildStream = await docker.buildImage(
    { context: submissionDir, src: await fs.readdir(submissionDir) },
    { t: imageTag, networkmode: "none" } // no network during build
  );

  await new Promise((resolve, reject) => {
    docker.modem.followProgress(buildStream, (err, output) => {
      if (err) reject(err);
      else resolve(output);
    });
  });

  await updateStatus(submissionId, "deploying");

  const hostPort = await getFreePort();

  // Launch with strict resource limits
  const container = await docker.createContainer({
    Image: imageTag,
    name: `sandbox-${submissionId}`,
    ExposedPorts: { [`${langConfig.port}/tcp`]: {} },
    HostConfig: {
      PortBindings: { [`${langConfig.port}/tcp`]: [{ HostPort: String(hostPort) }] },
      // Resource isolation
      NanoCpus: Math.floor(parseFloat(CPU_LIMIT) * 1e9),
      Memory: parseInt(MEM_LIMIT) * 1024 * 1024,
      MemorySwap: parseInt(MEM_LIMIT) * 1024 * 1024, // no swap
      PidsLimit: 256,
      // Security hardening
      SecurityOpt: ["no-new-privileges"],
      CapDrop: ["ALL"],
      CapAdd: ["NET_BIND_SERVICE"],
      ReadonlyRootfs: false,
      NetworkMode: "iicpc-platform_platform-net",
      // I/O limits
      BlkioWeight: 300,
      Ulimits: [
        { Name: "nofile", Soft: 1024, Hard: 2048 },
        { Name: "nproc", Soft: 128, Hard: 256 },
      ],
    },
  });

  await container.start();

  // Wait for health
  let healthy = false;
  for (let i = 0; i < 20; i++) {
    await new Promise((r) => setTimeout(r, 1500));
    try {
      const inspect = await container.inspect();
      if (inspect.State.Running) {
        healthy = true;
        break;
      }
    } catch (_) {}
  }

  if (!healthy) {
    const logs = await container.logs({ stdout: true, stderr: true, tail: 100 });
    await container.remove({ force: true });
    throw new Error(`Container failed to start. Logs: ${logs}`);
  }

  await db.query(
    `UPDATE submissions SET container_id = $1, container_port = $2, image_tag = $3 WHERE id = $4`,
    [container.id, hostPort, imageTag, submissionId]
  );

  return { containerId: container.id, port: hostPort, imageTag };
}

// ── Routes ────────────────────────────────────────────────────────

// Middleware: attach submissionId before multer runs
app.use("/api/submit", (req, res, next) => {
  req.submissionId = crypto.randomUUID();
  next();
});

// POST /api/submit - Upload and sandbox a submission
app.post("/api/submit", upload.single("code"), async (req, res) => {
  const { contestantId, language } = req.body;
  const file = req.file;

  if (!file || !contestantId) {
    return res.status(400).json({ error: "Missing code file or contestantId" });
  }

  const submissionId = req.submissionId;

  try {
    // Record in DB
    await db.query(
      `INSERT INTO submissions (id, contestant_id, filename, language, status)
       VALUES ($1, $2, $3, $4, 'pending')`,
      [submissionId, contestantId, file.originalname, language || "unknown"]
    );

    res.status(202).json({ submissionId, status: "pending" });

    // Async processing
    setImmediate(async () => {
      try {
        const submissionDir = path.join(STORAGE_PATH, submissionId);

        // Detect language
        const files = await fs.readdir(submissionDir);
        let langConfig =
          language && LANGUAGE_CONFIGS[language]
            ? LANGUAGE_CONFIGS[language]
            : Object.values(LANGUAGE_CONFIGS).find((c) => c.detect(files));

        if (!langConfig) {
          langConfig = LANGUAGE_CONFIGS.python; // fallback
        }

        const result = await buildAndLaunch(submissionId, submissionDir, langConfig);
        await updateStatus(submissionId, "running", result);

        console.log(`[submission-engine] ${submissionId} live on port ${result.port}`);
      } catch (err) {
        console.error(`[submission-engine] Build failed for ${submissionId}:`, err.message);
        await updateStatus(submissionId, "failed", { error: err.message });
      }
    });
  } catch (err) {
    console.error("[submission-engine] Submit error:", err.message);
    res.status(500).json({ error: err.message });
  }
});

// GET /api/submission/:id - Poll status
app.get("/api/submission/:id", async (req, res) => {
  const cached = await redisClient.get(`submission:${req.params.id}:status`);
  if (cached) return res.json({ status: cached });

  const result = await db.query("SELECT * FROM submissions WHERE id = $1", [req.params.id]);
  if (!result.rows[0]) return res.status(404).json({ error: "Not found" });

  res.json(result.rows[0]);
});

// DELETE /api/submission/:id - Teardown sandbox
app.delete("/api/submission/:id", async (req, res) => {
  const { rows } = await db.query(
    "SELECT container_id, container_port, image_tag FROM submissions WHERE id = $1",
    [req.params.id]
  );
  if (!rows[0]) return res.status(404).json({ error: "Not found" });

  const { container_id, container_port, image_tag } = rows[0];

  try {
    if (container_id) {
      const container = docker.getContainer(container_id);
      await container.stop({ t: 5 }).catch(() => {});
      await container.remove({ force: true }).catch(() => {});
    }
    if (image_tag) {
      await docker.getImage(image_tag).remove({ force: true }).catch(() => {});
    }
    if (container_port) {
      await redisClient.sRem("active-ports", String(container_port));
    }
    await db.query("UPDATE submissions SET status = 'terminated' WHERE id = $1", [req.params.id]);
    res.json({ status: "terminated" });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// Health
app.get("/health", (req, res) => res.json({ status: "ok", service: "submission-engine" }));

// ── Bootstrap ────────────────────────────────────────────────────
async function main() {
  await redisClient.connect();
  await producer.connect();
  await fs.mkdir(STORAGE_PATH, { recursive: true });

  app.listen(process.env.PORT || 3001, () => {
    console.log("[submission-engine] Ready on port", process.env.PORT || 3001);
  });

  // Cleanup orphaned containers on startup
  const containers = await docker.listContainers({ all: true });
  for (const c of containers) {
    if (c.Names.some((n) => n.startsWith("/sandbox-"))) {
      const inspect = await docker.getContainer(c.Id).inspect();
      if (!inspect.State.Running) {
        await docker.getContainer(c.Id).remove({ force: true }).catch(() => {});
      }
    }
  }
}

main().catch((err) => {
  console.error("[submission-engine] Fatal:", err);
  process.exit(1);
});
