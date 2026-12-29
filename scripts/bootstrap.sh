#!/usr/bin/env bash
# IICPC Platform Bootstrap — Windows/Mac/Linux compatible
set -euo pipefail

RED='\033[0;31m'; GREEN='\033[0;32m'; YELLOW='\033[1;33m'
CYAN='\033[0;36m'; BOLD='\033[1m'; NC='\033[0m'

log()  { echo -e "${CYAN}[iicpc]${NC} $*"; }
ok()   { echo -e "${GREEN}[✓]${NC} $*"; }
warn() { echo -e "${YELLOW}[!]${NC} $*"; }
err()  { echo -e "${RED}[✗]${NC} $*"; exit 1; }

# ── Preflight ──────────────────────────────────────────────
log "Running preflight checks…"
command -v docker >/dev/null 2>&1 || err "Docker not found. Install Docker Desktop."
ok "Docker $(docker --version | grep -oE '[0-9]+\.[0-9]+' | head -1) detected"

# ── Reset if requested ─────────────────────────────────────
if [[ "${1:-}" == "--reset" ]]; then
  warn "Resetting all volumes and containers…"
  docker compose down -v --remove-orphans 2>/dev/null || true
  ok "Reset complete"
fi

# ── Frontend dist ──────────────────────────────────────────
log "Preparing frontend…"
mkdir -p frontend/dist
cp frontend/index.html frontend/dist/index.html
ok "Frontend dist ready"

# ── Build images ───────────────────────────────────────────
log "Building Docker images (first run takes ~2-3 min)…"
docker compose build --parallel
ok "All images built"

# ── Bring everything up ────────────────────────────────────
log "Starting all services…"
docker compose up -d

# ── Wait for healthy ───────────────────────────────────────
log "Waiting for services to become healthy (up to 3 min on Windows)…"

wait_healthy() {
  local name=$1
  local max=$2
  local waited=0
  echo -n "    Waiting for $name "
  while true; do
    STATUS=$(docker inspect --format='{{.State.Health.Status}}' "$name" 2>/dev/null || echo "missing")
    if [[ "$STATUS" == "healthy" ]]; then
      echo -e " ${GREEN}✓${NC}"
      return 0
    fi
    if [[ "$STATUS" == "unhealthy" ]]; then
      echo -e " ${RED}✗ unhealthy${NC}"
      echo "    Logs: docker logs $name --tail 20"
      return 1
    fi
    if [[ $waited -ge $max ]]; then
      echo -e " ${YELLOW}timeout (continuing anyway)${NC}"
      return 0
    fi
    echo -n "."
    sleep 5
    waited=$((waited + 5))
  done
}

wait_healthy iicpc-redis       60
wait_healthy iicpc-redpanda    120
wait_healthy iicpc-timescaledb 120

# ── Done ───────────────────────────────────────────────────
echo ""
echo -e "${BOLD}${GREEN}════════════════════════════════════════${NC}"
echo -e "${BOLD}${GREEN}  IICPC Platform is LIVE 🚀${NC}"
echo -e "${BOLD}${GREEN}════════════════════════════════════════${NC}"
echo ""
echo -e "  ${CYAN}Dashboard:${NC}         http://localhost"
echo -e "  ${CYAN}Leaderboard API:${NC}   http://localhost:3000/api/leaderboard"
echo -e "  ${CYAN}Submission Engine:${NC} http://localhost:3001/health"
echo -e "  ${CYAN}Bot Fleet:${NC}         http://localhost:3002/health"
echo -e "  ${CYAN}Telemetry:${NC}         http://localhost:3003/health"
echo ""
echo -e "  ${YELLOW}Logs:${NC}   docker compose logs -f"
echo -e "  ${YELLOW}Stop:${NC}   docker compose down"
echo -e "  ${YELLOW}Reset:${NC}  ./scripts/bootstrap.sh --reset"
echo ""
