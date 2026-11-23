#!/usr/bin/env bash
# =============================================================================
# MarketPulseAI — Homelab Deployment Automation (mp.arrete.me)
# =============================================================================
# Usage:
#   bash scripts/deploy_homelab.sh [--tunnel | --tls] [--no-build]
#
# Modes:
#   --tunnel (default): Deploys with Cloudflare Tunnel (cloudflared).
#                       Zero router port-forwarding, CGNAT-friendly.
#   --tls             : Deploys with Caddy reverse-proxy on host ports 80/443.
#                       Requires router port-forwarding or public IP.
# =============================================================================

set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

# ANSI Colors
BOLD="\033[1m"
GREEN="\033[0;32m"
BLUE="\033[0;34m"
YELLOW="\033[0;33m"
RED="\033[0;31m"
RESET="\033[0m"

log_info()    { echo -e "${BLUE}[INFO]${RESET} $*"; }
log_success() { echo -e "${GREEN}[SUCCESS]${RESET} $*"; }
log_warn()    { echo -e "${YELLOW}[WARN]${RESET} $*"; }
log_error()   { echo -e "${RED}[ERROR]${RESET} $*"; }

MODE="tunnel"
BUILD_FLAG="--build"

# Parse CLI arguments
while [[ $# -gt 0 ]]; do
  case "$1" in
    --tunnel)
      MODE="tunnel"
      shift
      ;;
    --tls)
      MODE="tls"
      shift
      ;;
    --no-build)
      BUILD_FLAG=""
      shift
      ;;
    -h|--help)
      echo "MarketPulseAI Homelab Deployment Script"
      echo ""
      echo "Usage:"
      echo "  bash scripts/deploy_homelab.sh [OPTIONS]"
      echo ""
      echo "Options:"
      echo "  --tunnel      Deploy using Cloudflare Tunnel overlay (default, zero router ports)"
      echo "  --tls         Deploy using direct Caddy TLS overlay on ports 80/443"
      echo "  --no-build    Skip rebuilding Docker images"
      echo "  -h, --help    Show this help message"
      exit 0
      ;;
    *)
      log_error "Unknown option: $1"
      exit 1
      ;;
  esac
done

echo -e "${BOLD}======================================================================${RESET}"
echo -e "${BOLD} MarketPulseAI — Homelab Deployment for mp.arrete.me (${MODE^^})${RESET}"
echo -e "${BOLD}======================================================================${RESET}"

# 1. Check Docker & Compose prerequisites
if ! command -v docker >/dev/null 2>&1; then
  log_error "Docker is not installed. Please install Docker Engine: https://docs.docker.com/engine/install/"
  exit 1
fi

if ! docker info >/dev/null 2>&1; then
  log_error "Docker daemon is not running or current user lacks permissions. Start docker service and retry."
  exit 1
fi

if ! docker compose version >/dev/null 2>&1; then
  log_error "Docker Compose v2 plugin is required. Please install 'docker-compose-plugin'."
  exit 1
fi

# 2. Check .env configuration
if [[ ! -f .env ]]; then
  if [[ -f deploy/.env.homelab.example ]]; then
    log_warn ".env file not found. Creating from deploy/.env.homelab.example..."
    cp deploy/.env.homelab.example .env
    log_warn "Created .env. Please configure your secrets in .env before proceeding!"
    if [[ "$MODE" == "tunnel" ]]; then
      log_error "CLOUDFLARE_TUNNEL_TOKEN must be set in .env. Edit .env and re-run this script."
      exit 1
    fi
  else
    log_error ".env file missing and template deploy/.env.homelab.example not found."
    exit 1
  fi
fi

# Validate Cloudflare Tunnel Token if mode is tunnel
if [[ "$MODE" == "tunnel" ]]; then
  TUNNEL_TOKEN=$(grep -E "^CLOUDFLARE_TUNNEL_TOKEN=" .env | cut -d '=' -f2- | tr -d ' "' || true)
  if [[ -z "${TUNNEL_TOKEN:-}" && -z "${CLOUDFLARE_TUNNEL_TOKEN:-}" ]]; then
    log_error "CLOUDFLARE_TUNNEL_TOKEN is empty in .env."
    log_error "To use Cloudflare Tunnel:"
    log_error "  1. Go to https://one.dash.cloudflare.com/ (Zero Trust Dashboard -> Networks -> Tunnels)"
    log_error "  2. Create a tunnel named 'marketpulse-homelab' and select Docker"
    log_error "  3. Copy the token and paste into .env (CLOUDFLARE_TUNNEL_TOKEN=<token>)"
    log_error "  4. Set Public Hostname: mp.arrete.me -> HTTP -> caddy:80"
    log_error "  5. Re-run: bash scripts/deploy_homelab.sh --tunnel"
    exit 1
  fi
fi

# 3. Select Compose Overlay
if [[ "$MODE" == "tunnel" ]]; then
  OVERLAY_FILE="deploy/docker-compose.tunnel.yml"
else
  OVERLAY_FILE="deploy/docker-compose.demo-tls.yml"
fi

if [[ ! -f "$OVERLAY_FILE" ]]; then
  log_error "Overlay file $OVERLAY_FILE not found."
  exit 1
fi

COMPOSE_CMD="docker compose -f docker-compose.yml -f $OVERLAY_FILE"

# 4. Verify Model Artefacts
log_info "Verifying ML model bundle..."
if [[ ! -f model/artefacts/xgb_model.json || ! -f model/artefacts/scaler.pkl ]]; then
  log_warn "Model artifacts not found in model/artefacts/. Attempting bundle build..."
  if command -v uv >/dev/null 2>&1; then
    uv run --locked python -m model.evaluate \
      --csv data/fixtures/smoke_1m_v1.csv \
      --manifest data/manifests/fixture_smoke_v1.json \
      --output-dir reports/evaluation \
      --bundle-dir model/artefacts
  else
    log_info "uv not found locally; building bundle via API container image..."
    $COMPOSE_CMD build api
    $COMPOSE_CMD run --rm --no-deps api python -m model.evaluate \
      --csv data/fixtures/smoke_1m_v1.csv \
      --manifest data/manifests/fixture_smoke_v1.json \
      --output-dir reports/evaluation \
      --bundle-dir model/artefacts
  fi
fi
log_success "Model bundle verified."

# 5. Build & Start Infrastructure (Postgres & Kafka)
log_info "Starting database and message broker..."
if [[ -n "$BUILD_FLAG" ]]; then
  $COMPOSE_CMD build
fi
$COMPOSE_CMD up -d --wait --wait-timeout 120 postgres kafka
log_success "PostgreSQL and Kafka are healthy."

# 6. Initialize Kafka Topics
log_info "Initializing Kafka topics..."
$COMPOSE_CMD run --rm --no-deps init-kafka
log_success "Kafka topics created."

# 7. Execute Database Migrations
log_info "Applying PostgreSQL schema migrations..."
$COMPOSE_CMD exec -T postgres sh -ec '
  for f in /migrations/*.sql; do
    [ -f "$f" ] || continue
    psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB" -f "$f" >/dev/null
  done
'
log_success "Database migrations applied."

# 8. Start Application Services & Ingress
log_info "Starting consumers, workers, dbt-runner, and API gateway..."
$COMPOSE_CMD up -d bar-consumer dbt-runner api prediction-worker

if [[ "$MODE" == "tunnel" ]]; then
  log_info "Starting Caddy edge gateway and Cloudflare Tunnel daemon..."
  $COMPOSE_CMD up -d caddy cloudflared
else
  log_info "Starting Caddy TLS proxy (ports 80/443)..."
  $COMPOSE_CMD up -d caddy-tls
fi

# 9. Start Market Replay Producer
log_info "Starting market replay producer..."
$COMPOSE_CMD up -d producer
log_success "All containers deployed."

# 10. Health Check & Verification
log_info "Waiting for API readiness check on http://127.0.0.1:8000/health/ready..."
READY=0
for i in {1..30}; do
  if curl -s -f http://127.0.0.1:8000/health/ready >/dev/null 2>&1; then
    READY=1
    break
  fi
  sleep 2
done

if [[ "$READY" -eq 1 ]]; then
  log_success "API is READY and healthy!"
else
  log_warn "API healthcheck timed out. Checking container logs..."
  $COMPOSE_CMD logs api --tail 20
  log_error "Deployment healthcheck failed. Inspect logs with: $COMPOSE_CMD logs -f"
  exit 1
fi

# 11. Security Self-Test (Verify Read-Only Enforcement)
log_info "Verifying read-only security enforcement..."
MUTATION_STATUS=$(curl -s -o /dev/null -w "%{http_code}" -X POST http://127.0.0.1:8000/api/v1/predict || true)
if [[ "$MUTATION_STATUS" == "403" ]]; then
  log_success "Read-only enforcement verified (POST /api/v1/predict -> 403 Forbidden)."
else
  log_warn "Expected 403 Forbidden on POST /api/v1/predict, received: $MUTATION_STATUS"
fi

# 12. Completion Summary
echo ""
echo -e "${BOLD}======================================================================${RESET}"
echo -e "${GREEN}${BOLD} DEPLOYMENT SUCCESSFUL!${RESET}"
echo -e "${BOLD}======================================================================${RESET}"
echo -e " Public URL       : ${BOLD}https://mp.arrete.me${RESET}"
echo -e " Mode             : ${BOLD}${MODE^^}${RESET}"
echo -e " Local API        : http://127.0.0.1:8000"
echo -e " Health Endpoint  : http://127.0.0.1:8000/health/ready"
echo -e " Status & Logs    : $COMPOSE_CMD logs -f"
echo -e " Stop Stack       : $COMPOSE_CMD down"
echo -e "${BOLD}======================================================================${RESET}"
