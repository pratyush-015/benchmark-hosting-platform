#!/usr/bin/env bash
# ═══════════════════════════════════════════════════════════
# IICPC Platform — End-to-End Smoke Test
# Usage: ./scripts/smoke-test.sh
# Requires: curl, jq
# ═══════════════════════════════════════════════════════════
set -euo pipefail

BASE="http://localhost:3000"
RED='\033[0;31m'; GREEN='\033[0;32m'; CYAN='\033[0;36m'; NC='\033[0m'
pass() { echo -e "${GREEN}[PASS]${NC} $*"; }
fail() { echo -e "${RED}[FAIL]${NC} $*"; FAILURES=$((FAILURES+1)); }
step() { echo -e "${CYAN}───── $* ${NC}"; }
FAILURES=0

step "1 · Health checks"
for svc in "3000" "3001" "3002" "3003"; do
  STATUS=$(curl -sf "http://localhost:${svc}/health" | jq -r '.status' 2>/dev/null || echo "down")
  [ "$STATUS" = "ok" ] && pass "Service :${svc} healthy" || fail "Service :${svc} unhealthy"
done

step "2 · Register contestant"
REG=$(curl -sf -X POST "$BASE/api/auth/register" \
  -H "Content-Type: application/json" \
  -d '{"username":"smoke_test_'$(date +%s)'","email":"smoke'$(date +%s)'@test.com","teamName":"Smoke Team"}')
TOKEN=$(echo "$REG" | jq -r '.token')
CONTESTANT_ID=$(echo "$REG" | jq -r '.contestant.id')
[ -n "$TOKEN" ] && pass "Registered contestant $CONTESTANT_ID" || fail "Registration failed"

step "3 · Leaderboard endpoint"
LB=$(curl -sf "$BASE/api/leaderboard")
[ -n "$LB" ] && pass "Leaderboard endpoint responds" || fail "Leaderboard empty/error"

step "4 · Bot fleet health + status"
FL=$(curl -sf "http://localhost:3002/health")
ACTIVE=$(echo "$FL" | jq -r '.activeRuns')
[ "$ACTIVE" = "0" ] && pass "Bot fleet idle (activeRuns=0)" || fail "Unexpected active runs"

step "5 · Telemetry endpoint"
TL=$(curl -sf "http://localhost:3003/health")
RUNS=$(echo "$TL" | jq -r '.activeRuns')
[ "$RUNS" = "0" ] && pass "Telemetry ingester idle" || fail "Unexpected telemetry runs"

step "6 · TimescaleDB connectivity"
DB_CHECK=$(docker exec iicpc-timescaledb psql -U iicpc -d benchmarks -c "SELECT count(*) FROM contestants;" -t 2>/dev/null | xargs)
[[ "$DB_CHECK" =~ ^[0-9]+$ ]] && pass "TimescaleDB accessible (${DB_CHECK} contestants)" || fail "DB unreachable"

step "7 · Kafka topics"
TOPICS=$(docker exec iicpc-kafka kafka-topics --bootstrap-server localhost:9092 --list 2>/dev/null)
for topic in "telemetry-events" "run-events" "submission-events"; do
  echo "$TOPICS" | grep -q "$topic" && pass "Kafka topic '$topic' exists" || fail "Kafka topic '$topic' missing"
done

step "8 · Redis connectivity"
PONG=$(docker exec iicpc-redis redis-cli ping 2>/dev/null)
[ "$PONG" = "PONG" ] && pass "Redis responsive" || fail "Redis unreachable"

step "9 · Frontend serves HTML"
HTML=$(curl -sf "http://localhost/" | head -1)
echo "$HTML" | grep -qi "html" && pass "Frontend serving HTML" || fail "Frontend not serving"

# Summary
echo ""
if [ $FAILURES -eq 0 ]; then
  echo -e "${GREEN}All smoke tests passed ✓${NC}"
else
  echo -e "${RED}${FAILURES} test(s) failed ✗${NC}"
  exit 1
fi
