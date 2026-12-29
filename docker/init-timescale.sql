-- IICPC Benchmarking Platform - TimescaleDB Schema
-- Uses hypertables for efficient time-series storage of telemetry data

CREATE EXTENSION IF NOT EXISTS timescaledb CASCADE;

-- ──────────────────────────────────────────
-- CONTESTANTS & SUBMISSIONS
-- ──────────────────────────────────────────

CREATE TABLE IF NOT EXISTS contestants (
    id          UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    username    VARCHAR(64) UNIQUE NOT NULL,
    email       VARCHAR(255) UNIQUE NOT NULL,
    team_name   VARCHAR(128),
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS submissions (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    contestant_id   UUID NOT NULL REFERENCES contestants(id),
    filename        VARCHAR(255) NOT NULL,
    language        VARCHAR(32) NOT NULL,   -- cpp, rust, go, python
    status          VARCHAR(32) NOT NULL DEFAULT 'pending',
    -- pending | building | running | completed | failed | timeout
    container_id    VARCHAR(128),
    container_port  INTEGER,
    image_tag       VARCHAR(255),
    error_log       TEXT,
    submitted_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    completed_at    TIMESTAMPTZ
);

CREATE INDEX idx_submissions_contestant ON submissions(contestant_id);
CREATE INDEX idx_submissions_status ON submissions(status);

-- ──────────────────────────────────────────
-- BENCHMARK RUNS
-- ──────────────────────────────────────────

CREATE TABLE IF NOT EXISTS benchmark_runs (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    submission_id   UUID NOT NULL REFERENCES submissions(id),
    contestant_id   UUID NOT NULL REFERENCES contestants(id),
    status          VARCHAR(32) NOT NULL DEFAULT 'queued',
    -- queued | warming_up | running | analyzing | completed | failed
    bot_count       INTEGER NOT NULL DEFAULT 100,
    duration_secs   INTEGER NOT NULL DEFAULT 60,
    composite_score DOUBLE PRECISION,
    started_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    ended_at        TIMESTAMPTZ
);

CREATE INDEX idx_runs_submission ON benchmark_runs(submission_id);
CREATE INDEX idx_runs_contestant ON benchmark_runs(contestant_id);

-- ──────────────────────────────────────────
-- RAW TELEMETRY (time-series hypertable)
-- ──────────────────────────────────────────

CREATE TABLE IF NOT EXISTS order_events (
    time            TIMESTAMPTZ NOT NULL,
    run_id          UUID NOT NULL,
    bot_id          VARCHAR(64) NOT NULL,
    order_id        VARCHAR(64) NOT NULL,
    order_type      VARCHAR(16) NOT NULL,   -- LIMIT, MARKET, CANCEL
    side            VARCHAR(4),             -- BUY, SELL
    price           DOUBLE PRECISION,
    quantity        DOUBLE PRECISION,
    latency_us      INTEGER NOT NULL,       -- microseconds
    status_code     INTEGER NOT NULL,       -- HTTP / WS response code
    acknowledged    BOOLEAN NOT NULL DEFAULT FALSE,
    fill_price      DOUBLE PRECISION,
    fill_qty        DOUBLE PRECISION,
    correct         BOOLEAN                 -- price-time priority validated
);

SELECT create_hypertable('order_events', 'time', if_not_exists => TRUE);

CREATE INDEX ON order_events (run_id, time DESC);
CREATE INDEX ON order_events (bot_id, time DESC);

-- ──────────────────────────────────────────
-- AGGREGATED METRICS (per-run snapshots)
-- ──────────────────────────────────────────

CREATE TABLE IF NOT EXISTS run_metrics_snapshots (
    time            TIMESTAMPTZ NOT NULL,
    run_id          UUID NOT NULL,
    tps             DOUBLE PRECISION NOT NULL,   -- transactions per second
    p50_latency_us  DOUBLE PRECISION NOT NULL,
    p90_latency_us  DOUBLE PRECISION NOT NULL,
    p99_latency_us  DOUBLE PRECISION NOT NULL,
    error_rate      DOUBLE PRECISION NOT NULL,   -- 0.0 - 1.0
    active_bots     INTEGER NOT NULL,
    fill_accuracy   DOUBLE PRECISION NOT NULL    -- 0.0 - 1.0
);

SELECT create_hypertable('run_metrics_snapshots', 'time', if_not_exists => TRUE);

CREATE INDEX ON run_metrics_snapshots (run_id, time DESC);

-- Continuous aggregate for fast leaderboard queries
CREATE MATERIALIZED VIEW IF NOT EXISTS run_summary
WITH (timescaledb.continuous) AS
SELECT
    run_id,
    time_bucket('5 seconds', time) AS bucket,
    AVG(tps) AS avg_tps,
    MAX(tps) AS peak_tps,
    AVG(p99_latency_us) AS avg_p99_us,
    MIN(p99_latency_us) AS best_p99_us,
    AVG(error_rate) AS avg_error_rate,
    AVG(fill_accuracy) AS avg_fill_accuracy
FROM run_metrics_snapshots
GROUP BY run_id, bucket
WITH NO DATA;

SELECT add_continuous_aggregate_policy('run_summary',
    start_offset => INTERVAL '1 hour',
    end_offset   => INTERVAL '5 seconds',
    schedule_interval => INTERVAL '5 seconds'
);

-- ──────────────────────────────────────────
-- LEADERBOARD VIEW
-- ──────────────────────────────────────────

CREATE OR REPLACE VIEW leaderboard AS
SELECT
    c.id AS contestant_id,
    c.username,
    c.team_name,
    br.id AS run_id,
    br.composite_score,
    br.status,
    br.started_at,
    br.ended_at,
    s.language,
    RANK() OVER (ORDER BY br.composite_score DESC NULLS LAST) AS rank
FROM contestants c
JOIN submissions s ON s.contestant_id = c.id
JOIN benchmark_runs br ON br.submission_id = s.id
WHERE br.status = 'completed'
  AND br.composite_score IS NOT NULL
ORDER BY br.composite_score DESC;
